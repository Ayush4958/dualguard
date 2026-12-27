package main

import (
	"github.com/Ayush4958/dualguard/apps/demo/internal/demokit"
)

// Domain aliases pointing to the shared demo order domain models.
type (
	CreateOrderRequest = demokit.CreateOrderRequest
	Order              = demokit.Order
	OrderPlacedEvent   = demokit.OrderPlacedEvent
)
