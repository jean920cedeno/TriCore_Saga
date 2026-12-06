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
	Exchange              = "saga.events"
	DLX                   = "saga.dlx"
	DLQ                   = "saga.dlq"
	QueueAuditoria        = "c.auditoria"
	MaxRetries            = 3
	publishConfirmTimeout = 1500 * time.Millisecond
	requeueConfirmTimeout = 5 * time.Second
	retryBackoff          = 500 * time.Millisecond
)

type Client struct {
	mu        sync.RWMutex
	pubMu     sync.Mutex
	conn      *amqp.Connection
	pubCh     *amqp.Channel
	consumeCh *amqp.Channel
}

func Connect() (*Client, error) {
	user := envOr("RABBITMQ_USER", "tricore")
	pass := envOr("RABBITMQ_PASSWORD", "tricore_dev")
	host := envOr("RABBITMQ_HOST", "localhost")
	port := envOr("RABBITMQ_PORT", "5672")

	for i := 0; i < 30; i++ {
		conn, pubCh, consumeCh, err := connectOnce(user, pass, host, port)
		if err == nil {
			return &Client{conn: conn, pubCh: pubCh, consumeCh: consumeCh}, nil
		}
		time.Sleep(time.Second)
	}
	return nil, fmt.Errorf("rabbitmq dial: no se pudo establecer la conexion tras 30 intentos")
}

func connectOnce(user, pass, host, port string) (*amqp.Connection, *amqp.Channel, *amqp.Channel, error) {
	conn, err := amqp.DialConfig(
		fmt.Sprintf("amqp://%s:%s@%s:%s/", user, pass, host, port),
		amqp.Config{Dial: amqp.DefaultDial(publishConfirmTimeout)},
	)
	if err != nil {
		return nil, nil, nil, err
	}
	consumeCh, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, nil, nil, err
	}
	if err := declareTopology(consumeCh); err != nil {
		consumeCh.Close()
		conn.Close()
		return nil, nil, nil, err
	}
	pubCh, err := conn.Channel()
	if err != nil {
		consumeCh.Close()
		conn.Close()
		return nil, nil, nil, err
	}
	if err := pubCh.Confirm(false); err != nil {
		pubCh.Close()
		consumeCh.Close()
		conn.Close()
		return nil, nil, nil, fmt.Errorf("habilitar publisher confirms: %w", err)
	}
	return conn, pubCh, consumeCh, nil
}

func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pubCh != nil {
		c.pubCh.Close()
	}
	if c.consumeCh != nil {
		c.consumeCh.Close()
	}
	if c.conn != nil {
		c.conn.Close()
	}
}

func declareTopology(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(Exchange, "topic", true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.ExchangeDeclare(DLX, "topic", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(DLQ, true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.QueueBind(DLQ, "#", DLX, false, nil); err != nil {
		return err
	}
	// Cola de auditoria: eventos de negocio que el servicio C registra.
	if _, err := ch.QueueDeclare(QueueAuditoria, true, false, false, false, amqp.Table{
		"x-dead-letter-exchange": DLX,
	}); err != nil {
		return err
	}
	for _, key := range []string{"reserva.creada", "reserva.liberada", "pedido.confirmado", "pago.procesado", "pago.rechazado"} {
		if err := ch.QueueBind(QueueAuditoria, key, Exchange, false, nil); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) ensurePubChannel() (*amqp.Channel, error) {
	c.mu.RLock()
	if c.conn != nil && !c.conn.IsClosed() && c.pubCh != nil && !c.pubCh.IsClosed() {
		ch := c.pubCh
		c.mu.RUnlock()
		return ch, nil
	}
	c.mu.RUnlock()

	c.mu.Lock()
	if c.conn != nil && !c.conn.IsClosed() {
		if c.pubCh != nil && !c.pubCh.IsClosed() {
			ch := c.pubCh
			c.mu.Unlock()
			return ch, nil
		}
		newPubCh, err := c.conn.Channel()
		if err == nil {
			if errConfirm := newPubCh.Confirm(false); errConfirm != nil {
				newPubCh.Close()
				c.mu.Unlock()
				return nil, fmt.Errorf("habilitar publisher confirms: %w", errConfirm)
			}
			oldPubCh := c.pubCh
			c.pubCh = newPubCh
			c.mu.Unlock()
			if oldPubCh != nil {
				oldPubCh.Close()
			}
			return newPubCh, nil
		}
	}
	c.mu.Unlock()

	// Conexion cerrada: intento unico acotado de reconexion para no bloquear gRPC.
	if err := c.reconnectOnce(); err != nil {
		return nil, fmt.Errorf("canal de publicacion rabbitmq no disponible: %w", err)
	}
	c.mu.RLock()
	ch := c.pubCh
	c.mu.RUnlock()
	if ch == nil || ch.IsClosed() {
		return nil, fmt.Errorf("canal de publicacion rabbitmq no disponible")
	}
	return ch, nil
}

func (c *Client) publishConfirmed(ctx context.Context, exchange, routingKey string, msg amqp.Publishing) error {
	pubCh, err := c.ensurePubChannel()
	if err != nil {
		return err
	}

	c.pubMu.Lock()
	confirm, err := pubCh.PublishWithDeferredConfirmWithContext(ctx, exchange, routingKey, false, false, msg)
	c.pubMu.Unlock()
	if err != nil {
		return err
	}
	if confirm == nil {
		return fmt.Errorf("confirmacion diferida nula (canal sin confirm mode)")
	}

	acked, err := confirm.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !acked {
		return fmt.Errorf("broker NACK en exchange=%q routingKey=%q", exchange, routingKey)
	}
	return nil
}

// Publish publica un evento de negocio de forma persistente con publisher confirms.
// Usa un timeout acotado (1500ms) inferior al deadline gRPC del Servicio A.
func (c *Client) Publish(tipo, routingKey, correlacionID string, datos map[string]any) error {
	eventID := uuid.NewString()
	payload := map[string]any{
		"eventId":       eventID,
		"tipo":          tipo,
		"fecha":         time.Now().UTC().Format(time.RFC3339),
		"correlacionId": correlacionID,
		"datos":         datos,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		log.Printf("rabbitmq: error serializando evento tipo=%s routingKey=%s eventId=%s correlacionId=%s: %v",
			tipo, routingKey, eventID, correlacionID, err)
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), publishConfirmTimeout)
	defer cancel()

	err = c.publishConfirmed(ctx, Exchange, routingKey, amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		ContentType:  "application/json",
		Body:         body,
	})
	if err != nil {
		log.Printf("rabbitmq: fallo publicando/confirmando tipo=%s routingKey=%s eventId=%s correlacionId=%s: %v",
			tipo, routingKey, eventID, correlacionID, err)
		return err
	}

	log.Printf("rabbitmq: evento publicado (confirmado) tipo=%s routingKey=%s eventId=%s correlacionId=%s",
		tipo, routingKey, eventID, correlacionID)
	return nil
}

// ConsumeAudit consume eventos de auditoria y los persiste de forma idempotente.
func (c *Client) ConsumeAudit(db *sql.DB) {
	for {
		c.mu.RLock()
		ch := c.consumeCh
		canalDisponible := ch != nil && !ch.IsClosed()
		c.mu.RUnlock()
		if !canalDisponible {
			c.reconnect()
			continue
		}
		msgs, err := ch.Consume(QueueAuditoria, "c-auditoria", false, false, false, false, nil)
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

func (c *Client) reconnectOnce() error {
	user := envOr("RABBITMQ_USER", "tricore")
	pass := envOr("RABBITMQ_PASSWORD", "tricore_dev")
	host := envOr("RABBITMQ_HOST", "localhost")
	port := envOr("RABBITMQ_PORT", "5672")
	conn, pubCh, consumeCh, err := connectOnce(user, pass, host, port)
	if err != nil {
		return err
	}
	c.mu.Lock()
	oldPubCh, oldConsumeCh, oldConn := c.pubCh, c.consumeCh, c.conn
	c.pubCh, c.consumeCh, c.conn = pubCh, consumeCh, conn
	c.mu.Unlock()
	if oldPubCh != nil {
		oldPubCh.Close()
	}
	if oldConsumeCh != nil {
		oldConsumeCh.Close()
	}
	if oldConn != nil {
		oldConn.Close()
	}
	log.Printf("rabbitmq: conexion y topologia recuperadas")
	return nil
}

func (c *Client) reconnect() {
	for {
		if err := c.reconnectOnce(); err == nil {
			return
		} else {
			log.Printf("rabbitmq: reconexion fallida: %v; nuevo intento en 2s", err)
			time.Sleep(2 * time.Second)
		}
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
		retries := retryCount(d.Headers)
		if retries < MaxRetries {
			nextRetry := retries + 1
			if errPub := c.requeueAudit(d, nextRetry); errPub != nil {
				log.Printf("auditoria: fallo reencolando intento %d/%d tipo=%s eventId=%s correlacionId=%s: %v; enviando a DLQ",
					nextRetry, MaxRetries, evento.Tipo, evento.EventID, evento.CorrelacionID, errPub)
				d.Nack(false, false)
				return
			}
			log.Printf("auditoria: persistencia fallida (intento %d/%d) tipo=%s eventId=%s correlacionId=%s: %v",
				nextRetry, MaxRetries, evento.Tipo, evento.EventID, evento.CorrelacionID, err)
			d.Ack(false)
			return
		}
		log.Printf("auditoria: reintentos agotados (%d/%d) tipo=%s eventId=%s correlacionId=%s, enviando a DLQ: %v",
			retries, MaxRetries, evento.Tipo, evento.EventID, evento.CorrelacionID, err)
		d.Nack(false, false)
		return
	}
	d.Ack(false)
	log.Printf("auditoria: evento registrado tipo=%s eventId=%s correlacionId=%s",
		evento.Tipo, evento.EventID, evento.CorrelacionID)
}

func (c *Client) requeueAudit(d amqp.Delivery, nextRetry int) error {
	time.Sleep(retryBackoff)

	headers := amqp.Table{}
	for k, v := range d.Headers {
		headers[k] = v
	}
	headers["x-retry-count"] = int32(nextRetry)

	contentType := d.ContentType
	if contentType == "" {
		contentType = "application/json"
	}

	ctx, cancel := context.WithTimeout(context.Background(), requeueConfirmTimeout)
	defer cancel()

	return c.publishConfirmed(ctx, "", QueueAuditoria, amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		ContentType:  contentType,
		Headers:      headers,
		Body:         d.Body,
	})
}

func retryCount(headers amqp.Table) int {
	if headers == nil {
		return 0
	}
	switch v := headers["x-retry-count"].(type) {
	case int:
		return v
	case int8:
		return int(v)
	case int16:
		return int(v)
	case int32:
		return int(v)
	case int64:
		return int(v)
	case uint8:
		return int(v)
	case uint16:
		return int(v)
	case uint32:
		return int(v)
	case uint64:
		return int(v)
	case float32:
		return int(v)
	case float64:
		return int(v)
	default:
		return 0
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

