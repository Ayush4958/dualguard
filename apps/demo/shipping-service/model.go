package main

import (
	"github.com/Ayush4958/dualguard/apps/demo/internal/demokit"
)

// Domain aliases pointing to the shared demo shipment domain models.
type (
	Shipment         = demokit.Shipment
	OrderPlacedEvent = demokit.OrderPlacedEvent
)
