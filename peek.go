package main

import (
	"context"
	"sort"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	maxPeekLimit     = 100
	defaultPeekLimit = 50
	maxValueChars    = 8192
)

func (k *KafkaAdmin) PeekRecent(ctx context.Context, topic string, partitionFilter *int, limitParam *int) (TopicMessagesResponse, error) {
	limit := defaultPeekLimit
	if limitParam != nil {
		limit = *limitParam
		if limit < 1 {
			limit = 1
		}
		if limit > maxPeekLimit {
			limit = maxPeekLimit
		}
	}

	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	details, err := k.adm.ListTopics(ctx, topic)
	if err != nil {
		return TopicMessagesResponse{}, wrapBadGateway("Failed to describe topic", err)
	}
	d, ok := details[topic]
	if !ok || d.Err != nil {
		return TopicMessagesResponse{}, errNotFound("Topic not found: " + topic)
	}

	partNums := d.Partitions.Numbers()
	sort.Slice(partNums, func(i, j int) bool { return partNums[i] < partNums[j] })

	var selected []int32
	for _, p := range partNums {
		if partitionFilter != nil && int(p) != *partitionFilter {
			continue
		}
		selected = append(selected, p)
	}
	if len(selected) == 0 {
		return TopicMessagesResponse{}, errNotFound("Partition not found on topic: " + topic)
	}

	ends, err := k.adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return TopicMessagesResponse{}, wrapBadGateway("Failed to list end offsets", err)
	}
	starts, err := k.adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return TopicMessagesResponse{}, wrapBadGateway("Failed to list start offsets", err)
	}

	perPartition := (limit + len(selected) - 1) / len(selected)
	if perPartition < 1 {
		perPartition = 1
	}

	parts := make(map[string]map[int32]kgo.Offset)
	parts[topic] = make(map[int32]kgo.Offset)
	anyData := false
	for _, p := range selected {
		endOff, okEnd := ends.Lookup(topic, p)
		beginOff, okBegin := starts.Lookup(topic, p)
		if !okEnd || endOff.Err != nil || !okBegin || beginOff.Err != nil {
			continue
		}
		end := endOff.Offset
		begin := beginOff.Offset
		if end <= begin {
			continue
		}
		start := end - int64(perPartition)
		if start < begin {
			start = begin
		}
		parts[topic][p] = kgo.NewOffset().At(start)
		anyData = true
	}

	resp := TopicMessagesResponse{
		Topic:     topic,
		Limit:     limit,
		Partition: partitionFilter,
		Messages:  []TopicMessage{},
	}
	if !anyData {
		return resp, nil
	}

	// Assign/seek style peek — no lasting consumer group (Admin event browser).
	reader, err := kgo.NewClient(
		kgo.SeedBrokers(k.brokers...),
		kgo.ClientID("byz-events-peek"),
		kgo.ConsumePartitions(parts),
		kgo.FetchMaxWait(2*time.Second),
	)
	if err != nil {
		return TopicMessagesResponse{}, wrapBadGateway("Failed to create peek consumer", err)
	}
	defer reader.Close()

	collected := make([]TopicMessage, 0, limit)
	deadline := time.Now().Add(4 * time.Second)
	for len(collected) < limit && time.Now().Before(deadline) {
		fetches := reader.PollFetches(ctx)
		if fetches.IsClientClosed() {
			break
		}
		iter := fetches.RecordIter()
		got := false
		for !iter.Done() {
			rec := iter.Next()
			got = true
			collected = append(collected, toTopicMessage(rec))
			if len(collected) >= limit {
				break
			}
		}
		if !got {
			break
		}
	}

	sort.Slice(collected, func(i, j int) bool {
		ti, tj := collected[i].Timestamp, collected[j].Timestamp
		if ti == nil && tj == nil {
			return collected[i].Offset > collected[j].Offset
		}
		if ti == nil {
			return false
		}
		if tj == nil {
			return true
		}
		if *ti != *tj {
			return *ti > *tj
		}
		return collected[i].Offset > collected[j].Offset
	})
	if len(collected) > limit {
		collected = collected[:limit]
	}
	resp.Messages = collected
	return resp, nil
}

func toTopicMessage(rec *kgo.Record) TopicMessage {
	var ts *int64
	if !rec.Timestamp.IsZero() {
		ms := rec.Timestamp.UnixMilli()
		if ms >= 0 {
			ts = &ms
		}
	}
	var key *string
	if rec.Key != nil {
		s := string(rec.Key)
		key = &s
	}
	var value *string
	truncated := false
	if rec.Value != nil {
		s := string(rec.Value)
		if len(s) > maxValueChars {
			s = s[:maxValueChars]
			truncated = true
		}
		value = &s
	}
	return TopicMessage{
		Partition: int(rec.Partition),
		Offset:    rec.Offset,
		Timestamp: ts,
		Key:       key,
		Value:     value,
		Truncated: truncated,
	}
}
