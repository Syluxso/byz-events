package main

// JSON shapes match Admin EventsAdminService / LogViewerService contracts.

type TopicSummary struct {
	Name         string `json:"name"`
	Partitions   int    `json:"partitions"`
	EndOffsetSum int64  `json:"endOffsetSum"`
}

type PartitionDetail struct {
	Partition int   `json:"partition"`
	EndOffset int64 `json:"endOffset"`
}

type TopicDetail struct {
	Name       string            `json:"name"`
	Partitions []PartitionDetail `json:"partitions"`
	Configs    map[string]string `json:"configs"`
}

type CreateTopicRequest struct {
	Name              string            `json:"name"`
	Partitions        *int              `json:"partitions"`
	ReplicationFactor *int              `json:"replicationFactor"`
	Configs           map[string]string `json:"configs"`
}

type BootstrapTopicsResponse struct {
	Created  []string `json:"created"`
	Existing []string `json:"existing"`
}

type LagPartition struct {
	Topic           string `json:"topic"`
	Partition       int    `json:"partition"`
	EndOffset       int64  `json:"endOffset"`
	CommittedOffset int64  `json:"committedOffset"`
	Lag             int64  `json:"lag"`
}

type TopicMessage struct {
	Partition int     `json:"partition"`
	Offset    int64   `json:"offset"`
	Timestamp *int64  `json:"timestamp"`
	Key       *string `json:"key"`
	Value     *string `json:"value"`
	Truncated bool    `json:"truncated"`
}

type TopicMessagesResponse struct {
	Topic     string         `json:"topic"`
	Limit     int            `json:"limit"`
	Partition *int           `json:"partition"`
	Messages  []TopicMessage `json:"messages"`
}

type LogEntry struct {
	Ts        string  `json:"ts"`
	Level     string  `json:"level"`
	Logger    string  `json:"logger"`
	Message   string  `json:"message"`
	Exception *string `json:"exception"`
}

type problem struct {
	Title  string `json:"title"`
	Detail string `json:"detail"`
	Status int    `json:"status"`
}
