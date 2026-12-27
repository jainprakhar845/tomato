package redis

// Redis key builders from PLAN §6. Redis is the hot path only, never the
// source of truth.

// DispatchReadyStream is the single global stream of READY-order dispatch jobs.
const DispatchReadyStream = "dispatch:ready"

// DispatchConsumerGroup is the consumer group shared by dispatch workers.
const DispatchConsumerGroup = "workers"

// GeoRidersKey is the GEO set of rider positions for a city.
func GeoRidersKey(cityID string) string {
	return "geo:riders:" + cityID
}

// PingKey is the online-presence key for a rider (60s TTL).
func PingKey(riderID string) string {
	return "ping:" + riderID
}

// PosKey is the hash holding a rider's last position (lat, lng, ts).
func PosKey(riderID string) string {
	return "pos:" + riderID
}

// OrdersOfRiderKey is the set of order ids a rider is currently serving.
func OrdersOfRiderKey(riderID string) string {
	return "orders_of:rider:" + riderID
}

// OrderGeoKey is the hash holding an order's geometry and status for ETA.
func OrderGeoKey(orderID string) string {
	return "ordergeo:" + orderID
}

// OrderEventsChannel is the pub/sub channel for tracking events of an order.
func OrderEventsChannel(orderID string) string {
	return "events:order:" + orderID
}

// OrderEventsPattern matches every order tracking channel.
const OrderEventsPattern = "events:order:*"
