package main

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type KafkaAdmin struct {
	brokers []string
	client  *kgo.Client
	adm     *kadm.Client
}

func NewKafkaAdmin(brokers []string) (*KafkaAdmin, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("byz-events"),
		kgo.RequestTimeoutOverhead(5*time.Second),
	)
	if err != nil {
		return nil, err
	}
	return &KafkaAdmin{brokers: brokers, client: client, adm: kadm.NewClient(client)}, nil
}

func (k *KafkaAdmin) Close() {
	k.adm.Close()
	k.client.Close()
}

// Ping asks the broker for metadata so readiness reflects real connectivity.
func (k *KafkaAdmin) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_, err := k.adm.BrokerMetadata(ctx)
	return err
}

func (k *KafkaAdmin) ListTopics(ctx context.Context) ([]TopicSummary, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	details, err := k.adm.ListTopics(ctx)
	if err != nil {
		return nil, fmt.Errorf("list topics: %w", err)
	}

	names := make([]string, 0, len(details))
	for name, d := range details {
		if d.Err != nil {
			continue
		}
		// Skip internal topics in the Admin list? Java includes all listTopics().names()
		// which typically excludes internals unless ListInternal. kadm ListTopics includes
		// non-internal by default. Match Java: all non-error topics.
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]TopicSummary, 0, len(names))
	for _, name := range names {
		sum, err := k.topicSummary(ctx, name, details[name])
		if err != nil {
			return nil, err
		}
		out = append(out, sum)
	}
	return out, nil
}

func (k *KafkaAdmin) topicSummary(ctx context.Context, name string, d kadm.TopicDetail) (TopicSummary, error) {
	parts := d.Partitions.Numbers()
	if len(parts) == 0 {
		return TopicSummary{Name: name, Partitions: 0, EndOffsetSum: 0}, nil
	}
	ends, err := k.adm.ListEndOffsets(ctx, name)
	if err != nil {
		return TopicSummary{}, fmt.Errorf("end offsets %s: %w", name, err)
	}
	var sum int64
	ends.Each(func(off kadm.ListedOffset) {
		if off.Err == nil {
			sum += off.Offset
		}
	})
	return TopicSummary{Name: name, Partitions: len(parts), EndOffsetSum: sum}, nil
}

func (k *KafkaAdmin) GetTopic(ctx context.Context, name string) (TopicDetail, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	details, err := k.adm.ListTopics(ctx, name)
	if err != nil {
		return TopicDetail{}, fmt.Errorf("describe topic: %w", err)
	}
	d, ok := details[name]
	if !ok || d.Err != nil {
		// A filtered metadata lookup can lag a just-created topic (and some
		// brokers cache the negative answer per name). Confirm with the full
		// listing before answering 404; this only costs a call on the miss path.
		all, err := k.adm.ListTopics(ctx)
		if err != nil {
			return TopicDetail{}, fmt.Errorf("describe topic: %w", err)
		}
		if d, ok = all[name]; !ok || d.Err != nil {
			return TopicDetail{}, errNotFound("Topic not found: " + name)
		}
	}

	ends, err := k.adm.ListEndOffsets(ctx, name)
	if err != nil {
		return TopicDetail{}, fmt.Errorf("end offsets: %w", err)
	}

	partNums := d.Partitions.Numbers()
	sort.Slice(partNums, func(i, j int) bool { return partNums[i] < partNums[j] })
	partitions := make([]PartitionDetail, 0, len(partNums))
	for _, p := range partNums {
		var end int64
		if off, ok := ends.Lookup(name, p); ok && off.Err == nil {
			end = off.Offset
		}
		partitions = append(partitions, PartitionDetail{Partition: int(p), EndOffset: end})
	}

	configs := map[string]string{}
	cfgResp, err := k.adm.DescribeTopicConfigs(ctx, name)
	if err == nil {
		for _, res := range cfgResp {
			if res.Err != nil {
				continue
			}
			for _, c := range res.Configs {
				// Mirror Java: non-default, non-sensitive only.
				if !c.Sensitive && c.Source != kmsg.ConfigSourceDefaultConfig {
					configs[c.Key] = c.MaybeValue()
				}
			}
		}
	}

	return TopicDetail{Name: name, Partitions: partitions, Configs: configs}, nil
}

func (k *KafkaAdmin) CreateTopic(ctx context.Context, req CreateTopicRequest) (TopicDetail, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	name := strings.TrimSpace(req.Name)
	if name == "" {
		return TopicDetail{}, errBadRequest("name is required")
	}

	// Existence check against the full listing rather than a filtered
	// lookup: a filtered metadata query for a name that does not exist yet
	// can leave a cached negative answer on some brokers, which then hides
	// the topic from the read-back below. Creating topics is rare, so the
	// full listing is cheap.
	existing, err := k.adm.ListTopics(ctx)
	if err != nil {
		return TopicDetail{}, fmt.Errorf("list topics: %w", err)
	}
	if d, ok := existing[name]; ok && d.Err == nil {
		return TopicDetail{}, errConflict("Topic already exists: " + name)
	}

	partitions := int32(3)
	if req.Partitions != nil && *req.Partitions > 0 {
		partitions = int32(*req.Partitions)
	}
	rf := int16(1)
	if req.ReplicationFactor != nil && *req.ReplicationFactor > 0 {
		rf = int16(*req.ReplicationFactor)
	}

	var cfgPtrs map[string]*string
	if len(req.Configs) > 0 {
		cfgPtrs = make(map[string]*string, len(req.Configs))
		for key, val := range req.Configs {
			cfgPtrs[key] = kadm.StringPtr(val)
		}
	}

	resp, err := k.adm.CreateTopics(ctx, partitions, rf, cfgPtrs, name)
	if err != nil {
		return TopicDetail{}, fmt.Errorf("create topic: %w", err)
	}
	if res, ok := resp[name]; ok && res.Err != nil {
		if isTopicExists(res.Err) {
			return TopicDetail{}, errConflict("Topic already exists: " + name)
		}
		return TopicDetail{}, fmt.Errorf("create topic: %w", res.Err)
	}

	// Metadata propagation is not instant; poll briefly instead of a fixed
	// sleep so a slow controller does not turn a successful create into a 404.
	deadline := time.Now().Add(3 * time.Second)
	for {
		detail, err := k.GetTopic(ctx, name)
		if err == nil || time.Now().After(deadline) || ctx.Err() != nil {
			return detail, err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (k *KafkaAdmin) BootstrapPlatformTopics(ctx context.Context) (BootstrapTopicsResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	details, err := k.adm.ListTopics(ctx)
	if err != nil {
		return BootstrapTopicsResponse{}, fmt.Errorf("list topics: %w", err)
	}

	created := make([]string, 0)
	existing := make([]string, 0)

	for _, pt := range platformTopics {
		if d, ok := details[pt.Name]; ok && d.Err == nil {
			existing = append(existing, pt.Name)
			continue
		}
		resp, err := k.adm.CreateTopics(ctx, pt.Partitions, pt.ReplicationFactor, nil, pt.Name)
		if err != nil {
			return BootstrapTopicsResponse{}, fmt.Errorf("bootstrap %s: %w", pt.Name, err)
		}
		if res, ok := resp[pt.Name]; ok && res.Err != nil {
			if isTopicExists(res.Err) {
				existing = append(existing, pt.Name)
				continue
			}
			return BootstrapTopicsResponse{}, fmt.Errorf("bootstrap %s: %w", pt.Name, res.Err)
		}
		created = append(created, pt.Name)
	}

	return BootstrapTopicsResponse{Created: created, Existing: existing}, nil
}

func (k *KafkaAdmin) ListConsumerGroups(ctx context.Context) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	groups, err := k.adm.ListGroups(ctx)
	if err != nil {
		return nil, fmt.Errorf("list groups: %w", err)
	}
	return groups.Groups(), nil
}

func (k *KafkaAdmin) GetGroupLag(ctx context.Context, groupID string) ([]LagPartition, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	committed, err := k.adm.FetchOffsets(ctx, groupID)
	if err != nil {
		if isGroupNotFound(err) {
			return nil, errNotFound("Consumer group not found: " + groupID)
		}
		return nil, fmt.Errorf("fetch offsets: %w", err)
	}

	if len(committed) == 0 {
		return []LagPartition{}, nil
	}

	topics := make([]string, 0, len(committed))
	for topic := range committed {
		topics = append(topics, topic)
	}
	ends, err := k.adm.ListEndOffsets(ctx, topics...)
	if err != nil {
		return nil, fmt.Errorf("end offsets: %w", err)
	}

	out := make([]LagPartition, 0)
	for topic, partitions := range committed {
		for partition, off := range partitions {
			if off.Err != nil {
				continue
			}
			committedOffset := off.At
			var endOffset int64
			if end, ok := ends.Lookup(topic, partition); ok && end.Err == nil {
				endOffset = end.Offset
			}
			lag := endOffset - committedOffset
			if committedOffset < 0 {
				lag = endOffset
			}
			if lag < 0 {
				lag = 0
			}
			out = append(out, LagPartition{
				Topic:           topic,
				Partition:       int(partition),
				EndOffset:       endOffset,
				CommittedOffset: committedOffset,
				Lag:             lag,
			})
		}
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].Topic != out[j].Topic {
			return out[i].Topic < out[j].Topic
		}
		return out[i].Partition < out[j].Partition
	})
	return out, nil
}

func isTopicExists(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "TOPIC_ALREADY_EXISTS") || strings.Contains(s, "already exists")
}

func isGroupNotFound(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "GROUP_ID_NOT_FOUND") || strings.Contains(s, "not found")
}
