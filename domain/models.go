package domain

import "time"

// Queue represents an ActiveMQ Queue and its statistics
type Queue struct {
	Address            string
	RoutingType        string
	Durable            bool
	Filter             string
	MaxConsumers       int
	PurgeOnNoConsumers bool
	Name               string
	Pending            int64 // Number Of Pending Messages
	Consumers          int64 // Number Of Consumers
	Enqueued           int64 // Messages Enqueued
	Dequeued           int64 // Messages Dequeued
	DispatchCount      int64 // Messages Dispatched
	InFlightCount      int64 // Messages In-Flight
	ExpiredCount       int64 // Messages Expired
	MemoryPercentUsage int   // Queue Memory Usage Percentage
	MemoryUsageBytes   int64 // Actual memory bytes used
	MemoryLimit        int64 // Queue memory limit
	StoreMessageSize   int64 // Actual disk bytes used by persistent messages
	Paused             bool  // Queue delivery paused status
	Paging             bool  // Queue delivery paging status
	ScheduledCount     int64 // Messages scheduled for future delivery
	DeliveringCount    int64 // Messages currently being delivered to consumers
}

// Message represents an ActiveMQ Message retrieved via STOMP or Jolokia
type Message struct {
	MessageID     string
	CorrelationID string
	Persistence   string
	Priority      int
	Redelivered   bool
	ReplyTo       string
	Timestamp     time.Time
	Type          string
	Headers       map[string]string
	Properties    map[string]string
	Body          string
}

// QueueDetail represents extended statistics and consumers of a Queue
type QueueDetail struct {
	Name               string
	QueueSize          int64
	ConsumerCount      int64
	EnqueueCount       int64
	DequeueCount       int64
	InFlightCount      int64
	ExpiredCount       int64
	DispatchCount      int64
	ProducerCount      int64
	MemoryUsageBytes   int64
	MemoryPercentUsage int
	StoreMessageSize   int64
	AverageBlockedTime float64
	Consumers          []Consumer
	Producers          []Producer

	// Artemis specific metadata
	Address            string
	RoutingType        string
	Durable            bool
	Temporary          bool
	Filter             string
	MaxConsumers       int
	PurgeOnNoConsumers bool
	Exclusive          bool
	NonDestructive     bool
	GroupRebalance     bool
	RingSize           int64
	ForwardingAddress  string
	DeadLetterAddress  string
	ExpiryAddress      string
	User               string
	ScheduledCount     int64
	ID                 string
	Paused             bool
	DeliveringCount    int64
	MessagesExpired    int64
	MessagesKilled     int64
}

// Consumer represents a client connected to a Queue
type Consumer struct {
	ConsumerID          string
	ClientID            string
	ConnectionID        string
	DestinationName     string
	RemoteAddress       string
	PID                 string // Extracted from ClientID or ConnectionID
	Uptime              string // Calculated from timestamp in ClientID
	Enqueues            int64
	Dequeues            int64
	PrefetchSize        int
	Exclusive           bool
	Retroactive         bool
	DispatchedQueueSize int64
	PendingQueueSize    int64
	Filter              string
}

// Connection represents a client connection to the broker
type Connection struct {
	Name          string
	RemoteAddress string
	Active        bool
	Slow          bool
	CreationTime  int64
	Protocol      string
	ClientID      string
	SessionCount  int
}

type BrokerStats struct {
	MemoryPercentUsage int
	StorePercentUsage  int
	TempPercentUsage   int
	StoreLimit         int64
	CPUUsage           float64
	TotalEnqueueCount  int64
	TotalDequeueCount  int64
	TotalProducerCount int64
	TotalConsumerCount int64
	Uptime             string
	NodeID             string
	BrokerName         string
	Active             bool
}

type JVMStats struct {
	HeapMemoryUsed          int64
	HeapMemoryMax           int64
	NonHeapMemoryUsed       int64
	ThreadCount             int
	PeakThreadCount         int
	OpenFileDescriptorCount int64
	MaxFileDescriptorCount  int64
	AvailableProcessors     int
	SystemLoadAverage       float64
	LoadedClassCount        int
}

// Address represents an Artemis Address
type Address struct {
	Name                string
	RoutingTypes        []string
	BoundQueues         int
	Messages            int64
	AddressLimitPercent int
	Paging              bool
	AddressSize         int64
	Paused              bool
}

type Topic struct {
	Name          string
	EnqueueCount  int64
	DequeueCount  int64
	ConsumerCount int64
}

// Producer represents an ActiveMQ message producer client
type Producer struct {
	ProducerID      string
	ClientID        string
	ConnectionID    string
	DestinationName string
	DestinationType string // "Queue" or "Topic"
	RemoteAddress   string
	SentCount       int64
	BlockedTime     int64
	User            string
}

// TopicDetail represents extended statistics and active clients of a Topic
type TopicDetail struct {
	Name          string
	ConsumerCount int64
	EnqueueCount  int64
	DequeueCount  int64
	Subscribers   []Consumer
	Producers     []Producer
}

// Session represents an active client session on the broker
type Session struct {
	ID            string
	ConnectionID  string
	User          string
	CreationTime  int64
	ConsumerCount int
	ProducerCount int
	Closed        bool
}

// JMXOperationArg represents a single parameter of a JMX MBean operation.
type JMXOperationArg struct {
	Name string
	Type string
	Desc string
}

// JMXOperation represents an executable JMX MBean operation discovered via Jolokia list.
type JMXOperation struct {
	Name       string
	ReturnType string
	Desc       string
	Args       []JMXOperationArg
}

// SystemProperty represents a single JVM system property key-value pair.
type SystemProperty struct {
	Key   string
	Value string
}

// ThreadInfo represents a live JVM thread from java.lang:type=Threading.
type ThreadInfo struct {
	ID           int64
	Name         string
	State        string
	BlockedCount int64
	WaitedCount  int64
	LockName     string
	InNative     bool
	Suspended    bool
	StackTrace   []string
}

// BrokerStatus represents Artemis ActiveMQServerControl overview metrics (Status tab).
type BrokerStatus struct {
	Version                   string
	Uptime                    string
	Started                   bool
	HAPolicy                  string
	Backup                    bool
	Clustered                 bool
	ReplicaSync               bool
	ConnectionCount           int64
	AddressMemoryUsageBytes   int64
	AddressMemoryUsagePercent int
	GlobalMaxSizeBytes        int64
	DiskStoreUsagePercent     float64
}

// Acceptor represents a broker network acceptor (e.g. hornetq, mqtt, amqp, stomp, artemis).
type Acceptor struct {
	Name             string
	Started          bool
	FactoryClassName string
	Scheme           string
	Host             string
	Port             string
	Protocols        string
	Parameters       map[string]string
}

// QueueRepository defines operations for managing Queues and their messages
type QueueRepository interface {
	GetBrokerStats() (BrokerStats, error)
	GetBrokerStatus() (BrokerStatus, error)
	GetAcceptors() ([]Acceptor, error)
	GetBrokerInfo() (string, error)
	BrokerType() string
	GetJVMStats() (JVMStats, error)
	GetQueues() ([]Queue, error)
	GetAddresses() ([]Address, error)
	GetTopics() ([]Topic, error)
	GetTopicDetail(name string) (*TopicDetail, error)
	GetQueueDetail(name string) (*QueueDetail, error)
	GetConnections() ([]Connection, error)
	GetAllConsumers() ([]Consumer, error)
	GetAllProducers() ([]Producer, error)
	GetSessions() ([]Session, error)
	GetSessionsByConnection(connectionID string) ([]Session, error)
	CreateQueue(name string) error
	DeleteQueue(name string) error
	PurgeQueue(name string) error
	CreateTopic(name string) error
	DeleteTopic(name string) error
	RemoveMessage(queueName string, messageID string) error
	MoveMessage(queueName string, messageID string, destQueue string) error
	CopyMessage(queueName string, messageID string, destQueue string) error
	RetryMessage(queueName string, messageID string) error
	RetryAllMessages(queueName string) (int, error)
	MoveAllMessages(queueName string, destQueue string) (int, error)
	PauseQueue(queueName, routingType string) error
	ResumeQueue(queueName, routingType string) error
	ResetQueueMessageCounter(queueName, routingType string) error
	PauseAddress(addressName string) error
	ResumeAddress(addressName string) error
	CloseConnection(connectionID string) error
	CloseConsumer(consumerID string) error
	GetSystemProperties() ([]SystemProperty, error)
	GetThreads() ([]ThreadInfo, error)
	ListJMXOperations(targetType, queueName, routingType string) ([]JMXOperation, error)
	ExecuteJMXOperation(targetType, queueName, routingType, operation string, args []interface{}) (string, error)
}

// MessageRepository defines operations for sending and manipulating Messages
type MessageRepository interface {
	BrowseQueue(queueName string) ([]Message, error)
	BrowseQueueWithPagination(queueName string, limit int, selector string) ([]Message, error)
	SendMessage(queueName string, correlationID string, ttl time.Duration, body string) error
	SendMessageWithHeaders(queueName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error
	SendTopicMessage(topicName string, correlationID string, ttl time.Duration, body string) error
	SendTopicMessageWithHeaders(topicName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error
	BrowseMessagesByCorrelationID(queueName string, correlationID string) ([]Message, error)
	DeleteMessagesByCorrelationID(queueName string, correlationID string) error
	DeleteMessagesBySelector(queueName string, selector string) error
	ConsumeMessageDestructive(queueName string) (string, error)
}
