package panewire

import "strings"

// A relayed lane.event carries its notify_type to the node, so the stall net
// can tell an info, which asks for nothing, from a new order (hk 10932;
// docs/quiet-delivery.md). The node parser counts a relay.inject's fields and
// rejects one it does not know, so the hub sends the field only on a
// connection whose node announced hubCapabilityRelayNotifyType.
const hubCapabilityRelayNotifyType = "relay_notify_type_v1"

// relayNotifyTypeInfo is the one type that is not a new order. Every other
// type, the empty (unknown) one included, is an order.
const relayNotifyTypeInfo = "info"

const relayNotifyTypeMaxBytes = 32

// validRelayNotifyType is the shape the node parser accepts in notify_type.
func validRelayNotifyType(value string) bool {
	return len(value) <= relayNotifyTypeMaxBytes && strings.Trim(value, "abcdefghijklmnopqrstuvwxyz_-") == ""
}

// relayWireNotifyType is the notify_type a relayed lane.event with this
// producer event id may carry. A held batch can hold orders, so it never
// carries one, and a value the node would reject is left out.
func relayWireNotifyType(eventID, notifyType string) string {
	if strings.HasPrefix(eventID, "held-") || !validRelayNotifyType(notifyType) {
		return ""
	}
	return notifyType
}
