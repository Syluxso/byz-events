package main

// Platform topics mirrored from Java events-service application.yml (byz.events.platform-topics).
var platformTopics = []platformTopic{
	{Name: "byz.iam.user", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.files.file", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.gateway.access", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.api.usage", Partitions: 3, ReplicationFactor: 1},
	{Name: "byz.dlq", Partitions: 3, ReplicationFactor: 1},
}

type platformTopic struct {
	Name              string
	Partitions        int32
	ReplicationFactor int16
}
