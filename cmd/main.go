package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/caarlos0/env/v11"
	pginfra "github.com/el10savio/ecommrt/src/infra/postgres"
	appkafka "github.com/el10savio/ecommrt/src/kafka"
	"github.com/el10savio/ecommrt/src/lib"
	"github.com/el10savio/ecommrt/src/pkg/logger"
	"github.com/el10savio/ecommrt/src/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/spf13/cobra"
	"go.opentelemetry.io/otel"
	otelprom "go.opentelemetry.io/otel/exporters/prometheus"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.uber.org/zap"
)

type config struct {
	KafkaBrokers string `env:"KAFKA_BROKERS"  envDefault:"localhost:9092"`
	DataFile     string `env:"DATA_FILE"      envDefault:"data/olist/olist_orders_dataset.csv"`
	NumWorkers   int    `env:"NUM_WORKERS"    envDefault:"10"`
	PostgresDSN  string `env:"POSTGRES_DSN"   envDefault:"postgres://user:pass@localhost:5432/ecommrt"`
	KafkaGroupID string `env:"KAFKA_GROUP_ID" envDefault:"orders-consumer"`
}

func setupOTel(ctx context.Context) (*sdkmetric.MeterProvider, error) {
	exporter, err := otelprom.New()
	if err != nil {
		return nil, fmt.Errorf("otel prometheus exporter: %w", err)
	}
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(exporter))
	otel.SetMeterProvider(provider)
	if err := metrics.Init(provider.Meter("ecommrt")); err != nil {
		return nil, fmt.Errorf("init metrics: %w", err)
	}
	return provider, nil
}

func mustBootstrap() (config, *zap.Logger) {
	cfg := config{}
	if err := env.Parse(&cfg); err != nil {
		log.Fatalf("parse config: %v", err)
	}
	zapLogger, err := logger.NewLogger()
	if err != nil {
		log.Fatalf("init logger: %v", err)
	}
	return cfg, zapLogger
}

func newProducerCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "producer",
		Short: "Load Olist orders CSV and publish events to Kafka",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, zapLogger := mustBootstrap()
			defer zapLogger.Sync()

			ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
			defer stop()

			provider, err := setupOTel(ctx)
			if err != nil {
				return err
			}
			defer provider.Shutdown(ctx)

			events, err := lib.LoadOrders(cfg.DataFile)
			if err != nil {
				return err
			}
			zapLogger.Info("orders loaded", zap.Int("count", len(events)))

			go func() {
				http.ListenAndServe(":2112", promhttp.Handler())
			}()

			producer := appkafka.NewProducer(cfg.KafkaBrokers, zapLogger)
			defer producer.Close()

			ch := make(chan lib.OrderEvent, cfg.NumWorkers)

			// feeder: walks the CSV once sequentially
			go func() {
				defer close(ch)
				for _, event := range events {
					select {
					case ch <- event:
					case <-ctx.Done():
						return
					}
				}
			}()

			// worker pool: drains the channel concurrently for throughput
			var wg sync.WaitGroup
			for range cfg.NumWorkers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for event := range ch {
						if err := producer.Publish(ctx, event); err != nil && ctx.Err() == nil {
							zapLogger.Warn("publish error", zap.Error(err))
						}
					}
				}()
			}

			wg.Wait()
			zapLogger.Info("all events published", zap.Int("count", len(events)))
			return nil
		},
	}
}

func newConsumerCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "consumer",
		Short: "Consume orders from Kafka and write to Postgres",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, zapLogger := mustBootstrap()
			defer zapLogger.Sync()

			ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
			defer stop()

			provider, err := setupOTel(ctx)
			if err != nil {
				return err
			}
			defer provider.Shutdown(ctx)

			pool, err := pginfra.Connect(ctx, cfg.PostgresDSN)
			if err != nil {
				return err
			}
			defer pool.Close()

			if err := pginfra.WaitForTable(ctx, pool, zapLogger); err != nil {
				return err
			}

			go func() {
				http.ListenAndServe(":2113", promhttp.Handler())
			}()

			consumer := appkafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaGroupID, zapLogger)
			defer consumer.Close()

			return consumer.Run(ctx, pginfra.NewStore(pool))
		},
	}
}

func main() {
	rootCmd := &cobra.Command{
		Use:          "server",
		Short:        "Ecommrt CDC pipeline",
		SilenceUsage: true,
	}
	rootCmd.AddCommand(newProducerCmd())
	rootCmd.AddCommand(newConsumerCmd())

	if err := rootCmd.Execute(); err != nil {
		os.Exit(1)
	}
}
