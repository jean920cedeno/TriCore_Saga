// Package rabbitmq encapsula la conexion a RabbitMQ del Servicio C:
// publicacion de eventos de pago y consumo de eventos de auditoria.
package rabbitmq

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"

	"tricore-saga/servicio-c/internal/store"
)

const (
	Exchange   = "saga.events"
	DLX        = "saga.dlx"
	DLQ        = "saga.dlq"
	MaxRetries = 3
)

type Client struct {
	mu   sync.RWMutex
	conn *amqp.Connection
	ch   *amqp.Channel
}

func Connect() (*Client, error) {
	user := envOr("RABBITMQ_USER", "tricore")
	pass := envOr("RABBITMQ_PASSWORD", "tricore_dev")
	host := envOr("RABBITMQ_HOST", "localhost")
	port := envOr("RABBITMQ_PORT", "5672")

	for i := 0; i < 30; i++ {
		conn, ch, err := connectOnce(user, pass, host, port)
		if err == nil {
			return &Client{conn: conn, ch: ch}, nil
		}
		time.Sleep(time.Second)
	}
	return nil, fmt.Errorf("rabbitmq dial: no se pudo establecer la conexion tras 30 intentos")
}

func connectOnce(user, pass, host, port string) (*amqp.Connection, *amqp.Channel, error) {
	conn, err := amqp.Dial(fmt.Sprintf("amqp://%s:%s@%s:%s/", user, pass, host, port))
	if err != nil {
		return nil, nil, err
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, nil, err
	}
	c := &Client{conn: conn, ch: ch}
	if err := c.declareTopology(); err != nil {
		ch.Close()
		conn.Close()
		return nil, nil, err
	}
	return conn, ch, nil
}

func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ch != nil {
		c.ch.Close()
	}
	if c.conn != nil {
		c.conn.Close()
	}
}

func (c *Client) declareTopology() error {
	if err := c.ch.ExchangeDeclare(Exchange, "topic", true, false, false, false, nil); err != nil {
		return err
	}
	if err := c.ch.ExchangeDeclare(DLX, "direct", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := c.ch.QueueDeclare(DLQ, true, false, false, false, nil); err != nil {
		return err
	}
	if err := c.ch.QueueBind(DLQ, "#", DLX, false, nil); err != nil {
		return err
	}
	// Cola de auditoria: eventos de negocio que el servicio C registra.
	if _, err := c.ch.QueueDeclare("c.auditoria", true, false, false, false, amqp.Table{
		"x-dead-letter-exchange": DLX,
	}); err != nil {
		return err
	}
	for _, key := range []string{"reserva.creada", "reserva.liberada", "pedido.confirmado", "pago.procesado", "pago.rechazado"} {
		if err := c.ch.QueueBind("c.auditoria", key, Exchange, false, nil); err != nil {
			return err
		}
	}
	return nil
}

// Publish publica un evento de negocio de forma persistente.
// No bloquea la operacion gRPC: los fallos de publicacion se registran
// (limitacion documentada: servicio C no usa outbox).
func (c *Client) Publish(tipo, routingKey, correlacionID string, datos map[string]any) {
	payload := map[string]any{
		"eventId":       uuid.NewString(),
		"tipo":          tipo,
		"fecha":         time.Now().UTC().Format(time.RFC3339),
		"correlacionId": correlacionID,
		"datos":         datos,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		log.Printf("rabbitmq: marshal evento: %v", err)
		return
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.ch == nil || c.ch.IsClosed() {
		log.Printf("rabbitmq: canal no disponible; evento %s no publicado", tipo)
		return
	}
	err = c.ch.PublishWithContext(context.Background(), Exchange, routingKey, false, false,
		amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "application/json",
			Body:         body,
		})
	if err != nil {
		log.Printf("rabbitmq: fallo publicando %s: %v", tipo, err)
	}
}

// ConsumeAudit consume eventos de auditoria y los persiste de forma idempotente.
func (c *Client) ConsumeAudit(db *sql.DB) {
	for {
		c.mu.RLock()
		ch := c.ch
		canalDisponible := ch != nil && !ch.IsClosed()
		c.mu.RUnlock()
		if !canalDisponible {
			c.reconnect()
			continue
		}
		msgs, err := ch.Consume("c.auditoria", "c-auditoria", false, false, false, false, nil)
		if err != nil {
			log.Printf("rabbitmq consume: %v; reconectando", err)
			c.reconnect()
			continue
		}
		for d := range msgs {
			c.handleAudit(db, d)
		}
		log.Printf("rabbitmq consume: canal cerrado; reconectando")
		c.reconnect()
	}
}

func (c *Client) reconnect() {
	user := envOr("RABBITMQ_USER", "tricore")
	pass := envOr("RABBITMQ_PASSWORD", "tricore_dev")
	host := envOr("RABBITMQ_HOST", "localhost")
	port := envOr("RABBITMQ_PORT", "5672")
	for {
		conn, ch, err := connectOnce(user, pass, host, port)
		if err == nil {
			c.mu.Lock()
			oldCh, oldConn := c.ch, c.conn
			c.ch, c.conn = ch, conn
			c.mu.Unlock()
			if oldCh != nil {
				oldCh.Close()
			}
			if oldConn != nil {
				oldConn.Close()
			}
			log.Printf("rabbitmq: conexion y topologia recuperadas")
			return
		}
		log.Printf("rabbitmq: reconexion fallida: %v; nuevo intento en 2s", err)
		time.Sleep(2 * time.Second)
	}
}

func (c *Client) handleAudit(db *sql.DB, d amqp.Delivery) {
	var evento struct {
		EventID       string          `json:"eventId"`
		Tipo          string          `json:"tipo"`
		CorrelacionID string          `json:"correlacionId"`
		Datos         json.RawMessage `json:"datos"`
	}
	if err := json.Unmarshal(d.Body, &evento); err != nil {
		log.Printf("auditoria: json invalido: %v", err)
		d.Nack(false, false)
		return
	}
	payload := string(d.Body)
	if len(payload) > 8000 {
		payload = payload[:8000]
	}
	if err := store.RegistrarAuditoria(context.Background(), db,
		evento.EventID, evento.Tipo, evento.CorrelacionID, payload); err != nil {
		log.Printf("auditoria: persistencia: %v", err)
		d.Nack(false, true) // requeue para reintento
		return
	}
	d.Ack(false)
	log.Printf("auditoria: %s eventId=%s correlacion=%s", evento.Tipo, evento.EventID, evento.CorrelacionID)
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

