package main

// Platform topics mirrored from Java events-service application.yml (byz.events.platform-topics).
var platformTopics = []platformTopic{
	{Name: "byz.iam.user", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.directory.tenant", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.directory.membership", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.notifications.intent", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.files.file", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.gateway.access", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.api.usage", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.search.query", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.search.index", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.chat.turn", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.chat.conversation", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.chat.context", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.chat.run", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.fetch.request", Partitions: 3, ReplicationFactor: 1},
	// byz-pay: audit trail of every mutation (secrets redacted), payment and
	// refund state, saved payment methods, and verified Stripe webhooks that
	// byz-api-gateway publishes for byz-pay to apply.
	{Name: "byz.pay.audit", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.pay.payment", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.pay.payment_method", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.pay.stripe.webhook", Partitions: 3, ReplicationFactor: 1},
	// byz-platform/fail ships actionable faults here (type fault.reported).
	{Name: "byz.faults", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.dlq", Partitions: 3, ReplicationFactor: 1},
}

type platformTopic struct {
	Name              string
	Partitions        int32
	ReplicationFactor int16
}
