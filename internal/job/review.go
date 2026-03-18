package job

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/elastic/go-elasticsearch/v8"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/segmentio/kafka-go"
	"review-job/internal/conf"
)

type ESClient struct {
	*elasticsearch.TypedClient
	index string
}

// 实现transport.Server方法，像http server一样一直执行
type JobWorker struct {
	kafkaReader *kafka.Reader
	esClient    *ESClient
	log         *log.Helper
}

// 定义Kafka中接收到的数据
type Msg struct {
	Type     string                   `json:"type"`
	Database string                   `json:"database"`
	Table    string                   `json:"table"`
	IsDdl    bool                     `json:"isDdl"`
	Data     []map[string]interface{} `json:"data"`
}

func NewJobWorker(rd *kafka.Reader, client *ESClient, logger log.Logger) *JobWorker {
	return &JobWorker{
		kafkaReader: rd,
		esClient:    client,
		log:         log.NewHelper(logger),
	}
}

func NewKafkaReader(cfg *conf.Kafka) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers: cfg.Brokers,
		GroupID: cfg.GroupId, // 指定消费者组id
		Topic:   cfg.Topic,
	})
}

func NewESClient(cfg *conf.ES) (*ESClient, error) {
	c := elasticsearch.Config{
		Addresses: cfg.Addresses,
	}

	client, err := elasticsearch.NewTypedClient(c)
	if err != nil {
		return nil, err
	}
	return &ESClient{
		TypedClient: client,
		index:       cfg.Index,
	}, nil
}

// 启动之后执行的
func (jw JobWorker) Start(ctx context.Context) error {
	jw.log.Debug("JobWorker start ...")
	// 1.从Kafka中获取Mysql中的数据变更的消息
	// 接收消息
	for {
		m, err := jw.kafkaReader.ReadMessage(ctx)
		if errors.Is(err, context.Canceled) {
			return nil
		}
		if err != nil {
			jw.log.Errorf("ReadMessage from kafka failed,err:%v", err)
			break
		}
		jw.log.Debugf("message at topic/partition/offset %v/%v/%v: %s = %s\n", m.Topic, m.Partition, m.Offset, string(m.Key), string(m.Value))

		// 2.将完整的评价写入ES
		msg := new(Msg)
		err = json.Unmarshal(m.Value, msg)
		if err != nil {
			jw.log.Errorf("unmarshal msg from kafka failed,err:%v", err)
			continue
		}
		if msg.Type == "Insert" {
			//新增
			for idx := range msg.Data {
				jw.indexDocument(msg.Data[idx])
			}

		} else {
			//更新
			for idx := range msg.Data {
				jw.updateDocument(msg.Data[idx])
			}
		}
	}
	return nil
}

// 结束之后调用的
func (jw JobWorker) Stop(_ context.Context) error {
	jw.log.Debug("JobWorker stop, close kafka reader")
	// 程序退出前关闭Reader
	return jw.kafkaReader.Close()
}

// indexDocument 索引文档
func (jw JobWorker) indexDocument(d map[string]interface{}) {
	reviewID := fmt.Sprintf("%v", d["review_id"])
	// 添加文档
	resp, err := jw.esClient.Index(jw.esClient.index).
		Id(reviewID).
		Document(d).
		Do(context.Background())
	if err != nil {
		jw.log.Errorf("indexing document failed, err:%v\n", err)
		return
	}
	jw.log.Debugf("result:%#v\n", resp.Result)
}

// updateDocument 更新文档
func (jw JobWorker) updateDocument(d map[string]interface{}) {
	reviewID := fmt.Sprintf("%v", d["review_id"])
	resp, err := jw.esClient.Update(jw.esClient.index, reviewID).
		Doc(d). // 使用结构体变量更新
		DocAsUpsert(true).
		Do(context.Background())
	if err != nil {
		jw.log.Errorf("update document failed, err:%v\n", err)
		return
	}
	jw.log.Debugf("result:%v\n", resp.Result)
}
