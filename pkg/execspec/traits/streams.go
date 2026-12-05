package traits

// StreamRow is one plugin type's per-plugin executor stream: the stream Zeus publishes its plan v2
// units to and the runner Elysium consumes it with (workplans/segments-and-arrays contract §9.6, ST1).
// Zeus (zeus/internal/application/services/stream_resolver.go) and Elysium
// (elysium/pkg/config/config.go setDefaults) both read this table, so the two lists cannot drift.
// The Atlas runner template keeps a copy (Atlas scripts/nats-keys/nats_keys.py EXECUTOR_STREAMS),
// which its tests compare with this table.
//
// A row's class is not here: sync and async are decided per run, and heavy comes from the rules
// file's heavy list (For). Plan v3 segments never travel on these streams (contract §1.1); they go on
// the class streams (execspec/segment ClassStreams). The per-plugin streams stay until phase 13.
type StreamRow struct {
	PluginType    string // "plugin-transform": the type Zeus routes on (after a trigger or embeddable unit is mapped to plugin-triggers or embedded-unit-executor)
	BaseStream    string // "TRANSFORM_REQUESTS": without the STACK suffix
	DurablePrefix string // "plugin-transform-consumer": Elysium's durable, "-<runner id>" appended for a customer runner
	RunnerKey     string // "plugin-transform": Elysium's runners.<key> config key
}

// streams is every per-plugin executor stream, in the order Elysium's config lists its runners.
var streams = []StreamRow{
	// No runner exists for http-client: Zeus maps plugin-http-trigger here, but routes every trigger
	// unit to plugin-triggers (publish_segment.go segmentProcessorType). Elysium disables the key by
	// default; the row stays, like every per-plugin stream, until phase 13.
	{"plugin-http-trigger", "HTTP_REQUESTS", "http-client-consumer", "http-client"},
	{"plugin-http-response", "HTTP_RESPONSE_REQUESTS", "http-response-consumer", "http-response"},
	{"plugin-csv-operations", "CSV_OPERATIONS", "csv-operations-consumer", "csv-operations"},
	{"plugin-xlsx-operations", "XLSX_OPERATIONS", "xlsx-operations-consumer", "xlsx-operations"},
	{"plugin-hl7-operations", "HL7_OPERATIONS", "hl7-operations-consumer", "hl7-operations"},
	{"plugin-esr-operation", "ESR_OPERATION_REQUESTS", "esr-operation-consumer", "esr-operation"},
	{"plugin-sftp-client", "SFTP_REQUESTS", "sftp-client-consumer", "plugin-sftp-client"},
	{"plugin-azure-blob", "AZURE_BLOB_REQUESTS", "plugin-azure-blob-consumer", "plugin-azure-blob"},
	{"plugin-redis", "REDIS_REQUESTS", "plugin-redis-consumer", "plugin-redis"},
	{"plugin-ms-teams", "MS_TEAMS_REQUESTS", "plugin-ms-teams-consumer", "plugin-ms-teams"},
	{"plugin-email", "EMAIL_REQUESTS", "plugin-email-consumer", "plugin-email"},
	{"plugin-triggers", "TRIGGERS_REQUESTS", "triggers-consumer", "triggers"},
	{"embedded-unit-executor", "EMBEDDED_UNIT_EXECUTOR", "embedded-unit-executor-consumer", "embedded-unit-executor"},
	{"plugin-stage-object", "STAGE_OBJECT_REQUESTS", "stage-object-consumer", "stage-object"},
	{"plugin-fhir-validator", "FHIR_VALIDATOR_REQUESTS", "fhir-validator-consumer", "fhir-validator"},
	{"plugin-terminology", "TERMINOLOGY_REQUESTS", "plugin-terminology-consumer", "plugin-terminology"},
	{"plugin-transform", "TRANSFORM_REQUESTS", "plugin-transform-consumer", "plugin-transform"},
	{"plugin-pdf", "PDF_REQUESTS", "plugin-pdf-consumer", "plugin-pdf"},
	{"plugin-mllp-send", "MLLP_SEND_REQUESTS", "plugin-mllp-send-consumer", "plugin-mllp-send"},
}

// Streams returns a copy of every per-plugin stream row.
func Streams() []StreamRow {
	return append([]StreamRow(nil), streams...)
}

// StreamFor is a plugin type's row; false for a type with no per-plugin stream of its own.
func StreamFor(pluginType string) (StreamRow, bool) {
	for _, r := range streams {
		if r.PluginType == pluginType {
			return r, true
		}
	}
	return StreamRow{}, false
}
