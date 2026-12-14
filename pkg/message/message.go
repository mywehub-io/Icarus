package message

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/wehubfusion/Icarus/pkg/execspec/segment"
)

// Metadata keys for JetStream delivery diagnostics (set when a Message is built from a JetStream message).
// Used by runners and services (e.g. Elysium) for grep-friendly correlation with redelivery / AckWait.
const (
	MetaJetStreamDeliverCount = "jetstream_deliver_count"
	MetaJetStreamStreamSeq    = "jetstream_stream_seq"
	MetaJetStreamConsumerSeq  = "jetstream_consumer_seq"
	MetaJetStreamNumPending   = "jetstream_num_pending"
	// MetaIcarusEnqueueUnixMs is set by the runner when a message is placed on the internal job queue (ms since epoch).
	MetaIcarusEnqueueUnixMs = "icarus_enqueue_unix_ms"
	// MetaTraceParent carries a W3C traceparent so a trace can span the publish->consume boundary.
	// Icarus's NATS publish path (pkg/message/service.go) is header-less (nc.Publish/js.Publish
	// take no header option), so the traceparent travels inside this already-serialized Metadata
	// map instead of a NATS message header — no NATS wire-format change needed. Set by a publisher
	// (e.g. Zeus's node_publisher.go) and read by Runner.processMessage before it starts its span.
	MetaTraceParent = "traceparent"
)

// Workflow represents workflow execution information
type Workflow struct {
	WorkflowID string `json:"workflowId"`
	RunID      string `json:"runId"`
}

// Node represents node information within a workflow
type Node struct {
	NodeID        string      `json:"nodeId"`
	Configuration interface{} `json:"configuration"`
}

// BlobReference contains information for fetching data from blob storage. A segment's result is
// always a blob (an archive of its output document), and the result message carries this
// reference to it.
type BlobReference struct {
	URL       string `json:"url"`       // Direct blob URL (for metadata/logging)
	SizeBytes int64  `json:"sizeBytes"` // Data size in bytes
}

// Payload represents the message payload data
type Payload struct {
	BlobReference *BlobReference `json:"blobReference,omitempty"` // Reference to the segment's result blob
	FieldMappings []FieldMapping `json:"fieldMappings,omitempty"` // Field mappings for extracting data from blob
	// Execution context fields (for convenience - also available in Workflow/Node/Metadata)
	CorrelationID string `json:"correlation_id,omitempty"` // Correlation ID for tracking related messages
	ExecutionID   string `json:"execution_id"`             // Unique identifier for this execution
	WorkflowID    string `json:"workflow_id"`              // Workflow identifier
	RunID         string `json:"run_id"`                   // Workflow run identifier
	NodeID        string `json:"node_id"`                  // Node identifier
}

// Output represents output destination information
type Output struct {
	DestinationType string `json:"destinationType"`
}

// FieldMapping represents field mapping between nodes
type FieldMapping struct {
	SourceNodeID         string   `json:"sourceNodeId"`
	SourceEndpoint       string   `json:"sourceEndpoint"`
	SourceSectionId      string   `json:"sourceSectionId,omitempty"` // e.g. "default" or "pluginError" for error-event handling
	DestinationEndpoints []string `json:"destinationEndpoints"`
	DestinationSectionId string   `json:"destinationSectionId,omitempty"`
	DataType             string   `json:"dataType"`
	Iterate              bool     `json:"iterate"`
	IsEventTrigger       bool     `json:"isEventTrigger,omitempty"` // True when this mapping is an event trigger (conditional execution)
	// ValueType is what the source port carries, from the plan (Zeus resolves the port type):
	// "" for data, ValueTypeByte for a file reference, ValueTypeRecords for a record stream.
	// Only a mapping typed here may hand a node a fileref.FileRef it will open.
	ValueType string `json:"valueType,omitempty"`
}

// Field mapping value types (FieldMapping.ValueType).
const (
	// ValueTypeByte marks a byte port: the value is a fileref.FileRef, passed, never descended into.
	ValueTypeByte = "BYTE"
	// ValueTypeRecords marks a record port: the value is a FileRef to an .ndjson file, or an array.
	ValueTypeRecords = "RECORDS"
)

// IsFile reports whether the mapping's value is a file reference (byte or records port).
func (f FieldMapping) IsFile() bool {
	return f.ValueType == ValueTypeByte || f.ValueType == ValueTypeRecords
}

// ConnectionDetails represents connection information
type ConnectionDetails struct {
	ConnectionID string          `json:"connectionId"`
	Type         string          `json:"type"`
	Config       json.RawMessage `json:"config"`
}

// SchemaDetails represents schema information
type SchemaDetails struct {
	SchemaID string          `json:"schemaId"`
	Name     string          `json:"name"`
	Fields   json.RawMessage `json:"fields"`
	Type     string          `json:"type,omitempty"` // "JSON"|"CSV"|"HL7"; omitempty = backwards compat
}

// EmbeddedNode is an inline node: one executed within a parent node, in the same process. The type
// and the JSON name embeddedNodes keep their names, which runners on older images read.
type EmbeddedNode struct {
	NodeID         string             `json:"nodeId"`
	Label          string             `json:"label,omitempty"`
	PluginType     string             `json:"pluginType"`
	Action         string             `json:"action,omitempty"` // Action name from node schema (e.g. "JSON Parser"); used to derive operation for processors
	Configuration  json.RawMessage    `json:"configuration"`
	Depth          int                `json:"depth"` // Dependency depth within the inline context
	ExecutionOrder int                `json:"executionOrder"`
	FieldMappings  []FieldMapping     `json:"fieldMappings,omitempty"`
	Connection     *ConnectionDetails `json:"connection,omitempty"`
	Schema         *SchemaDetails     `json:"schema,omitempty"`
}

// Message represents a structured message that can be sent over JetStream.
// All messages are serialized to JSON for transmission and include timestamps.
// Messages published to JetStream are persisted according to the stream's configuration.
type Message struct {
	// CorrelationID is a unique identifier for tracking related messages across the system
	CorrelationID string `json:"correlationId,omitempty"`

	// Workflow contains workflow execution information
	Workflow *Workflow `json:"workflow,omitempty"`

	// Node contains node information within the workflow
	Node *Node `json:"node,omitempty"`

	// Payload contains the message data
	Payload *Payload `json:"payload,omitempty"`

	// Output contains output destination information
	Output *Output `json:"output,omitempty"`

	// Metadata holds additional key-value pairs for the message
	Metadata map[string]string `json:"metadata,omitempty"`

	// EmbeddedNodes contains the inline nodes executed within the parent node
	EmbeddedNodes []EmbeddedNode `json:"embeddedNodes,omitempty"`

	// Connection contains connection details for the parent node
	Connection *ConnectionDetails `json:"connection,omitempty"`

	// Schema contains schema details for the parent node
	Schema *SchemaDetails `json:"schema,omitempty"`

	// CreatedAt is the timestamp when the message was created
	CreatedAt string `json:"createdAt"`

	// UpdatedAt is the timestamp when the message was last updated
	UpdatedAt string `json:"updatedAt"`

	// Segment is set only for a plan v3 dispatch (Olympus/docs/architecture/shared-contracts.md). A
	// runner that does not know it never sees it: segments travel only on the class streams.
	// EmbeddedNodes and Payload.FieldMappings are empty on a segment, except while a segment is one
	// v2 segment (the plan v2 bridge), when they are the segment's.
	Segment *segment.Dispatch `json:"segment,omitempty"`

	// SegmentRows are a segment engine's rows for the segment it ran, set on the processor's output
	// only, never on a dispatch. The success report copies them, with the Segment's id, plan hash
	// and archive format, into the ResultMessage.
	SegmentRows []segment.NodeStatusRow `json:"segmentRows,omitempty"`
	// SegmentResumedFromSeq is the checkpoint pointer seq a native segment resumed from, 0 for none
	// (see Olympus/docs/services/elysium/data-model.md); withSegment copies it into ResultMessage.ResumedFromSeq.
	SegmentResumedFromSeq int64 `json:"segmentResumedFromSeq,omitempty"`

	// jsMsg holds the original JetStream message for acknowledgment (not serialized)
	jsMsg jetstream.Msg `json:"-"`
}

// NewMessage creates a new message with timestamps
func NewMessage() *Message {
	now := time.Now().Format(time.RFC3339)
	return &Message{
		Metadata:  make(map[string]string),
		CreatedAt: now,
		UpdatedAt: now,
	}
}

// NewWorkflowMessage creates a new message with workflow information
func NewWorkflowMessage(workflowID, runID string) *Message {
	now := time.Now().Format(time.RFC3339)
	return &Message{
		Workflow: &Workflow{
			WorkflowID: workflowID,
			RunID:      runID,
		},
		Metadata:  make(map[string]string),
		CreatedAt: now,
		UpdatedAt: now,
	}
}

// WithCorrelationID sets the correlation ID for the message
func (m *Message) WithCorrelationID(correlationID string) *Message {
	m.CorrelationID = correlationID
	m.UpdatedAt = time.Now().Format(time.RFC3339)
	return m
}

// WithMetadata adds metadata to the message
func (m *Message) WithMetadata(key, value string) *Message {
	if m.Metadata == nil {
		m.Metadata = make(map[string]string)
	}
	m.Metadata[key] = value
	m.UpdatedAt = time.Now().Format(time.RFC3339)
	return m
}

// WithNode adds node information to the message
func (m *Message) WithNode(nodeID string, configuration interface{}) *Message {
	m.Node = &Node{
		NodeID:        nodeID,
		Configuration: configuration,
	}
	m.UpdatedAt = time.Now().Format(time.RFC3339)
	return m
}

// WithPayload adds the payload to the message, filling its execution context fields from the
// message's workflow, node and metadata.
func (m *Message) WithPayload() *Message {
	m.Payload = &Payload{}
	// Populate execution context fields from message structure if available
	if m.CorrelationID != "" {
		m.Payload.CorrelationID = m.CorrelationID
	}
	if m.Workflow != nil {
		m.Payload.WorkflowID = m.Workflow.WorkflowID
		m.Payload.RunID = m.Workflow.RunID
	}
	if m.Node != nil {
		m.Payload.NodeID = m.Node.NodeID
	}
	if m.Metadata != nil {
		if executionID := m.Metadata["execution_id"]; executionID != "" {
			m.Payload.ExecutionID = executionID
		}
	}
	m.UpdatedAt = time.Now().Format(time.RFC3339)
	return m
}

// WithOutput adds output information to the message
func (m *Message) WithOutput(destinationType string) *Message {
	m.Output = &Output{
		DestinationType: destinationType,
	}
	m.UpdatedAt = time.Now().Format(time.RFC3339)
	return m
}

// WithEmbeddedNodes adds inline nodes to the message
func (m *Message) WithEmbeddedNodes(nodes []EmbeddedNode) *Message {
	m.EmbeddedNodes = nodes
	m.UpdatedAt = time.Now().Format(time.RFC3339)
	return m
}

// WithConnection adds connection details to the message
func (m *Message) WithConnection(connection *ConnectionDetails) *Message {
	m.Connection = connection
	m.UpdatedAt = time.Now().Format(time.RFC3339)
	return m
}

// WithSchema adds schema details to the message
func (m *Message) WithSchema(schema *SchemaDetails) *Message {
	m.Schema = schema
	m.UpdatedAt = time.Now().Format(time.RFC3339)
	return m
}

// UpdateTimestamp updates the UpdatedAt timestamp to current time
func (m *Message) UpdateTimestamp() *Message {
	m.UpdatedAt = time.Now().Format(time.RFC3339)
	return m
}

// ToBytes serializes the message to JSON bytes
func (m *Message) ToBytes() ([]byte, error) {
	return json.Marshal(m)
}

// FromBytes deserializes a message from JSON bytes
func FromBytes(data []byte) (*Message, error) {
	var msg Message
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, err
	}
	return &msg, nil
}

// FromNATSMsg converts a NATS message to an SDK Message.
// Retained for consumers (e.g. Zeus) that receive messages over the core
// nats.go subscription APIs. The returned Message carries no JetStream
// acknowledgment handle; Ack/Nak/Term are no-ops.
func FromNATSMsg(natsMsg *nats.Msg) (*Message, error) {
	return FromBytes(natsMsg.Data)
}

// FromJetStreamMsg converts a JetStream message (new nats.go/jetstream API) to an
// SDK Message, attaching the acknowledgment handle and delivery metadata
// (jetstream_deliver_count, sequences, num_pending) to msg.Metadata.
func FromJetStreamMsg(jsMsg jetstream.Msg) (*Message, error) {
	msg, err := FromBytes(jsMsg.Data())
	if err != nil {
		return nil, err
	}
	msg.jsMsg = jsMsg
	AttachJetStreamMetadata(msg, jsMsg)
	return msg, nil
}

// Ack acknowledges the message, indicating successful processing.
// This tells NATS that the message has been processed and should not be redelivered.
func (m *Message) Ack() error {
	if m.jsMsg == nil {
		return nil // No JetStream message to acknowledge
	}
	return m.jsMsg.Ack()
}

// Nak negatively acknowledges the message, indicating processing failure.
// This tells NATS that the message processing failed and it may be redelivered.
func (m *Message) Nak() error {
	if m.jsMsg == nil {
		return nil // No JetStream message to nak
	}
	return m.jsMsg.Nak()
}

// InProgress extends the ack deadline, telling NATS the message is still being worked on.
//
// Durables are created without an explicit AckWait (see EnsureConsumer), so the server default
// of 30 seconds applies. Any handler that runs longer than that is redelivered while it is
// still executing, and after MaxDeliver attempts the message is exhausted mid-flight. Calling
// this periodically is the only way to hold the deadline open, because existing durables are
// never modified and so cannot be given a longer AckWait retroactively.
func (m *Message) InProgress() error {
	if m.jsMsg == nil {
		return nil // No JetStream message to extend
	}
	return m.jsMsg.InProgress()
}

// NakWithDelay negatively acknowledges the message and asks the server to redeliver it no
// sooner than delay. The redelivery still counts towards the consumer's MaxDeliver.
func (m *Message) NakWithDelay(delay time.Duration) error {
	if m.jsMsg == nil {
		return nil // No JetStream message to nak
	}
	return m.jsMsg.NakWithDelay(delay)
}

// Term terminates the message, indicating it should not be redelivered.
// Use this when a message cannot be processed and should not be retried.
func (m *Message) Term() error {
	if m.jsMsg == nil {
		return nil // No JetStream message to terminate
	}
	return m.jsMsg.Term()
}

// GetJetStreamMsg returns the underlying JetStream message for acknowledgment purposes.
// Returns nil if this message was not created from a JetStream message.
func (m *Message) GetJetStreamMsg() jetstream.Msg {
	return m.jsMsg
}

// AttachJetStreamMetadata copies JetStream MsgMetadata into msg.Metadata for logging and correlation.
// Non-JetStream messages are a no-op.
func AttachJetStreamMetadata(m *Message, jsMsg jetstream.Msg) {
	if m == nil || jsMsg == nil {
		return
	}
	meta, err := jsMsg.Metadata()
	if err != nil || meta == nil {
		return
	}
	if m.Metadata == nil {
		m.Metadata = make(map[string]string)
	}
	m.Metadata[MetaJetStreamDeliverCount] = strconv.FormatUint(meta.NumDelivered, 10)
	m.Metadata[MetaJetStreamStreamSeq] = strconv.FormatUint(meta.Sequence.Stream, 10)
	m.Metadata[MetaJetStreamConsumerSeq] = strconv.FormatUint(meta.Sequence.Consumer, 10)
	m.Metadata[MetaJetStreamNumPending] = strconv.FormatUint(meta.NumPending, 10)
}

// ValidateEmbeddedNodes validates the inline nodes structure
func (m *Message) ValidateEmbeddedNodes() error {
	if len(m.EmbeddedNodes) == 0 {
		return nil // No inline nodes is valid
	}

	// Check for duplicate node IDs
	seen := make(map[string]bool)
	for _, node := range m.EmbeddedNodes {
		if node.NodeID == "" {
			return fmt.Errorf("inline node missing NodeID")
		}
		if node.PluginType == "" {
			return fmt.Errorf("inline node %s missing PluginType", node.NodeID)
		}
		if seen[node.NodeID] {
			return fmt.Errorf("duplicate inline node ID: %s", node.NodeID)
		}
		seen[node.NodeID] = true
	}

	// Validate execution order sequence
	for _, node := range m.EmbeddedNodes {
		if node.ExecutionOrder < 0 {
			return fmt.Errorf("inline node %s has negative execution order", node.NodeID)
		}
	}

	// Validate field mappings reference valid nodes
	for _, node := range m.EmbeddedNodes {
		for _, mapping := range node.FieldMappings {
			if mapping.SourceNodeID != "" && mapping.SourceNodeID != m.Node.NodeID {
				// Check if source is another inline node
				found := false
				for _, other := range m.EmbeddedNodes {
					if other.NodeID == mapping.SourceNodeID {
						found = true
						break
					}
				}
				if !found {
					return fmt.Errorf("field mapping references unknown source node: %s", mapping.SourceNodeID)
				}
			}
		}
	}

	return nil
}

// HasEmbeddedNodes returns true if this message represents a segment (has inline nodes)
func (m *Message) HasEmbeddedNodes() bool {
	return len(m.EmbeddedNodes) > 0
}

// GetEmbeddedNodeByID returns an inline node by its ID
func (m *Message) GetEmbeddedNodeByID(nodeID string) *EmbeddedNode {
	for i := range m.EmbeddedNodes {
		if m.EmbeddedNodes[i].NodeID == nodeID {
			return &m.EmbeddedNodes[i]
		}
	}
	return nil
}

// GetEmbeddedNodesByOrder returns inline nodes sorted by execution order
func (m *Message) GetEmbeddedNodesByOrder() []EmbeddedNode {
	if len(m.EmbeddedNodes) == 0 {
		return nil
	}

	nodes := make([]EmbeddedNode, len(m.EmbeddedNodes))
	copy(nodes, m.EmbeddedNodes)

	// Sort by execution order
	for i := 0; i < len(nodes)-1; i++ {
		for j := i + 1; j < len(nodes); j++ {
			if nodes[i].ExecutionOrder > nodes[j].ExecutionOrder {
				nodes[i], nodes[j] = nodes[j], nodes[i]
			}
		}
	}

	return nodes
}

// HasConnection returns true if the message has connection details
func (m *Message) HasConnection() bool {
	return m.Connection != nil && m.Connection.ConnectionID != ""
}

// HasSchema returns true if the message has schema details
func (m *Message) HasSchema() bool {
	return m.Schema != nil && m.Schema.SchemaID != ""
}

// ResultMessage represents a segment execution result published to JetStream.
// This is a dedicated structure for result reporting, separate from execution request messages.
type ResultMessage struct {
	// Correlation ID for tracking related messages across the system
	CorrelationID string `json:"correlation_id,omitempty"`

	// Execution metadata
	ExecutionID string `json:"execution_id"` // Unique identifier for this execution
	WorkflowID  string `json:"workflow_id"`  // Workflow identifier
	RunID       string `json:"run_id"`       // Workflow run identifier
	NodeID      string `json:"node_id"`      // Node identifier

	// Execution status
	Status string `json:"status"` // "success", "failed", "skipped"

	// Result data: the blob holding the segment's output, always present on success.
	BlobReference *BlobReference  `json:"blob_reference,omitempty"`
	Events        json.RawMessage `json:"events,omitempty"` // Lightweight event outputs used for trigger evaluation

	// Error information (only present when status is "failed")
	Error *ResultError `json:"error,omitempty"`

	// Attempt is the JetStream delivery attempt that produced this result (NumDelivered), or 0
	// when unknown. A failed result is published once, by the last attempt: earlier transient
	// failures are retried by the runner and never reported (see runner.processMessage).
	Attempt int `json:"attempt,omitempty"`

	// Metadata
	PluginType      string `json:"plugin_type,omitempty"`       // Plugin type that processed the node
	ExecutionTimeMs int64  `json:"execution_time_ms,omitempty"` // Execution duration in milliseconds
	ResultSize      int    `json:"result_size,omitempty"`       // Size of result in bytes

	// TraceParent carries a W3C traceparent so a trace can span the Runner-processes-a-node ->
	// dispatcher-consumes-the-result boundary, mirroring MetaTraceParent on the inbound Message
	// (see that constant's doc comment for why this travels in the body rather than a NATS
	// header). Set by Runner.processMessage before ReportSuccess/ReportError and read by the
	// result consumer (e.g. Zeus's result_consumer.go) before it starts its own span.
	TraceParent string `json:"trace_parent,omitempty"`

	// Plan v3 (Olympus/docs/architecture/shared-contracts.md "Result message (Elysium to Zeus)"). A v2 segment's result sets none of these.
	SegmentID       string                  `json:"segment_id,omitempty"`        // the segment id (also NodeID)
	PlanHash        string                  `json:"plan_hash,omitempty"`         // the plan the segment ran from
	ArchiveFormat   int                     `json:"archive_format,omitempty"`    // 2
	Nodes           []segment.NodeStatusRow `json:"nodes,omitempty"`             // one row per node, Dispatch.Nodes order
	ResumedFromSeq  int64                   `json:"resumed_from_seq,omitempty"`  // checkpoint seq used, 0 = none
	EntryInputBytes int64                   `json:"entry_input_bytes,omitempty"` // bytes read across the boundary

	// Timestamps
	Timestamp time.Time `json:"timestamp"`  // When the result was generated
	CreatedAt string    `json:"created_at"` // ISO 8601 timestamp when message was created
	UpdatedAt string    `json:"updated_at"` // ISO 8601 timestamp when message was last updated
}

// ResultError contains error information for failed executions
type ResultError struct {
	Code      string `json:"code"`           // Error code (e.g., "INTERNAL_ERROR", "VALIDATION_ERROR")
	Message   string `json:"message"`        // Human-readable error message
	Retryable bool   `json:"retryable"`      // Whether the error is retryable (transient vs permanent)
	Type      string `json:"type,omitempty"` // Error type (e.g., "internal", "bad_request", "not_found")
	// Detail names the node inside the segment that failed and carries its own message, when the
	// failure says so. Zeus composes a connector step's error event from it (Olympus/docs/services/apollo/
	// connectors.md): the failing step's label, and an Error step's code and message exactly as authored.
	Detail *ErrorDetail `json:"detail,omitempty"`
}

// ErrorDetail is the structured part of a ResultError. Every field is optional.
type ErrorDetail struct {
	NodeID     string `json:"node_id,omitempty"`
	NodeLabel  string `json:"node_label,omitempty"`
	PluginType string `json:"plugin_type,omitempty"`
	// Code is an author's code (the Error plugin). Also copied to ResultError.Code.
	Code string `json:"code,omitempty"`
	// Message is the failing node's own message, without the segment's wrapping text.
	Message string `json:"message,omitempty"`
	// ItemPath is the failing item's index per loop level, outermost first (on
	// LOOP_ITEM_FAILED).
	ItemPath []int `json:"item_path,omitempty"`
}

// NewResultMessage creates a new result message with timestamps
func NewResultMessage(executionID, workflowID, runID, nodeID, status string) *ResultMessage {
	now := time.Now()
	return &ResultMessage{
		ExecutionID: executionID,
		WorkflowID:  workflowID,
		RunID:       runID,
		NodeID:      nodeID,
		Status:      status,
		Timestamp:   now,
		CreatedAt:   now.Format(time.RFC3339),
		UpdatedAt:   now.Format(time.RFC3339),
	}
}

// WithCorrelationID sets the correlation ID for the result message
func (r *ResultMessage) WithCorrelationID(correlationID string) *ResultMessage {
	r.CorrelationID = correlationID
	r.UpdatedAt = time.Now().Format(time.RFC3339)
	return r
}

// WithBlobReference sets the blob reference for the result
func (r *ResultMessage) WithBlobReference(blobRef *BlobReference) *ResultMessage {
	r.BlobReference = blobRef
	r.UpdatedAt = time.Now().Format(time.RFC3339)
	return r
}

// WithEvents sets lightweight event outputs for trigger evaluation
func (r *ResultMessage) WithEvents(events json.RawMessage) *ResultMessage {
	r.Events = events
	r.UpdatedAt = time.Now().Format(time.RFC3339)
	return r
}

// WithError sets the error information
func (r *ResultMessage) WithError(err *ResultError) *ResultMessage {
	r.Error = err
	r.Status = "failed"
	r.UpdatedAt = time.Now().Format(time.RFC3339)
	return r
}

// WithPluginType sets the plugin type
func (r *ResultMessage) WithPluginType(pluginType string) *ResultMessage {
	r.PluginType = pluginType
	r.UpdatedAt = time.Now().Format(time.RFC3339)
	return r
}

// WithExecutionTime sets the execution time in milliseconds
func (r *ResultMessage) WithExecutionTime(ms int64) *ResultMessage {
	r.ExecutionTimeMs = ms
	r.UpdatedAt = time.Now().Format(time.RFC3339)
	return r
}

// ToBytes serializes the result message to JSON bytes
func (r *ResultMessage) ToBytes() ([]byte, error) {
	return json.Marshal(r)
}

// FromBytes deserializes a result message from JSON bytes
func ResultMessageFromBytes(data []byte) (*ResultMessage, error) {
	var msg ResultMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, err
	}
	return &msg, nil
}

// FromNATSMsg converts a NATS message to a ResultMessage
func ResultMessageFromNATSMsg(natsMsg *nats.Msg) (*ResultMessage, error) {
	return ResultMessageFromBytes(natsMsg.Data)
}

// HasBlobReference returns true if the result is stored in blob storage
func (r *ResultMessage) HasBlobReference() bool {
	return r.BlobReference != nil && r.BlobReference.URL != ""
}

// HasEvents returns true if lightweight events payload is present
func (r *ResultMessage) HasEvents() bool {
	return len(r.Events) > 0
}

// IsSuccess returns true if the execution was successful
func (r *ResultMessage) IsSuccess() bool {
	return r.Status == "success"
}

// IsFailed returns true if the execution failed
func (r *ResultMessage) IsFailed() bool {
	return r.Status == "failed"
}

// IsSkipped returns true if the execution was skipped
func (r *ResultMessage) IsSkipped() bool {
	return r.Status == "skipped"
}

// IsRetryable returns true if the error is retryable (only meaningful for failed executions)
func (r *ResultMessage) IsRetryable() bool {
	return r.Error != nil && r.Error.Retryable
}
