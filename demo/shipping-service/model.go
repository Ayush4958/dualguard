package main

import (
	"dualguard/demo/internal/demokit"
)

// Domain aliases pointing to the shared demo shipment domain models.
type (
	Shipment         = demokit.Shipment
	OrderPlacedEvent = demokit.OrderPlacedEvent
)
