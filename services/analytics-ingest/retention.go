package main

import (
	"context"
	"errors"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"time"
)

// Kafka group offsets can expire independently of our receipt ledger. Before
// accepting an uncommitted partition again, verify that retained data reaches
// back to our last durable receipt. A fresh installation has no historical claim.
func (s Store) checkRetention(parent context.Context, client *kgo.Client, response *kmsg.OffsetFetchResponse) error {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	check := func(topic string, partition int32, offset int64, code int16) error {
		if code != 0 || offset >= 0 {
			return nil
		}
		var last *int64
		if err := s.Pool.QueryRow(ctx, "SELECT max(offset_id) FROM analytics.receipts WHERE topic=$1 AND partition_id=$2", topic, partition).Scan(&last); err != nil {
			return err
		}
		if last == nil {
			return nil
		}
		request := kmsg.NewPtrListOffsetsRequest()
		part := kmsg.NewListOffsetsRequestTopicPartition()
		part.Partition = partition
		part.Timestamp = -2
		request.Topics = []kmsg.ListOffsetsRequestTopic{{Topic: topic, Partitions: []kmsg.ListOffsetsRequestTopicPartition{part}}}
		result, err := client.Request(ctx, request)
		if err != nil {
			return err
		}
		answer := result.(*kmsg.ListOffsetsResponse)
		if len(answer.Topics) != 1 || len(answer.Topics[0].Partitions) != 1 {
			return errors.New("retention_unavailable")
		}
		found := answer.Topics[0].Partitions[0]
		if found.ErrorCode != 0 {
			return errors.New("retention_unavailable")
		}
		if found.Offset > *last+1 {
			return errors.New("retention_gap_requires_resnapshot")
		}
		return nil
	}
	for _, topic := range response.Topics {
		for _, part := range topic.Partitions {
			if err := check(topic.Topic, part.Partition, part.Offset, part.ErrorCode); err != nil {
				return err
			}
		}
	}
	for _, group := range response.Groups {
		for _, topic := range group.Topics {
			for _, part := range topic.Partitions {
				if err := check(topic.Topic, part.Partition, part.Offset, part.ErrorCode); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
