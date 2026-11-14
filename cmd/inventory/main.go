// Command inventory is the Inventory service entry point. It only reads config,
// opens connections and starts the HTTP server; the logic lives in internal/inventory.
//
// Run: go run ./cmd/inventory
// Listens on 8082 by default; override with the PORT env var.
//
// TODO: once A's service template (internal/platform) is on main, replace the
// gin setup below with platform.New("inventory") to get /healthz, /metrics,
// request id and shared logging. inventory.Routes already takes a gin router,
// so only this file changes.
package main

import (
	"log"
	"os"

	"github.com/gin-gonic/gin"

	"flashsale/internal/inventory"
)

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8082"
	}

	r := gin.New()
	r.Use(gin.Logger(), gin.Recovery()) // request log line + turn panics into 500s
	inventory.New().Routes(r)

	log.Printf("inventory listening on :%s", port)
	log.Fatal(r.Run(":" + port))
}
