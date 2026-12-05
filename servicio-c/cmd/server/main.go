package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	_ "github.com/lib/pq"
	"google.golang.org/grpc"

	"tricore-saga/servicio-c/internal/pagos"
	pagopb "tricore-saga/servicio-c/internal/gen"
	"tricore-saga/servicio-c/internal/rabbitmq"
	"tricore-saga/servicio-c/internal/store"
)

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	dbURL := envOr("DATABASE_URL", "postgres://tricore:tricore_dev@localhost:5432/servicio_c?sslmode=disable")

	db, err := sql.Open("postgres", dbURL)
	if err != nil {
		log.Fatalf("postgres: %v", err)
	}
	defer db.Close()
	for i := 0; i < 30; i++ {
		if err = db.Ping(); err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		log.Fatalf("postgres no disponible: %v", err)
	}
	if err := store.Migrate(context.Background(), db); err != nil {
		log.Fatalf("migracion: %v", err)
	}
	log.Println("PostgreSQL servicio_c listo")

	// RabbitMQ: publicador de eventos de pago + consumidor de auditoria.
	rmq, err := rabbitmq.Connect()
	if err != nil {
		log.Fatalf("rabbitmq: %v", err)
	}
	defer rmq.Close()
	go rmq.ConsumeAudit(db)

	svc := pagos.NewService(db, rmq)
	grpcServer := grpc.NewServer()
	pagopb.RegisterPagoServiceServer(grpcServer, svc)

	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("listen grpc: %v", err)
	}
	log.Println("gRPC PagoService escuchando en :50051")
	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("grpc serve: %v", err)
		}
	}()

	// Health HTTP simple para healthchecks.
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"status":"ok","servicio":"servicio-c"}`)
	})
	log.Println("HTTP health en :8082")
	log.Fatal(http.ListenAndServe(":8082", nil))
}
