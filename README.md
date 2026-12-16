# Icarus: WeHub's contract and platform library for Go

Icarus holds what more than one WeHub service shares: the message types every unit travels in, the
execution contract Zeus and Elysium both read, the schema engine, blob storage and file references,
error types, and the platform library for audit events and jobs. It holds no execution code.

## Execution lives in Elysium

The inline runtime and its processors (`pkg/embedded`), the runner (`pkg/runner`, `pkg/runner/argus`),
the client (`pkg/client`), the resolver (`pkg/resolver`), the records reader (`pkg/records`) and their
internal NATS and tracing helpers moved into Elysium, unchanged apart from import paths:

| Was | Now (Olympus) |
| --- | --- |
| `pkg/embedded`, `pkg/embedded/runtime` | `elysium/internal/engine/runtime` |
| `pkg/embedded/processors/...` | `elysium/internal/plugins/...` |
| `pkg/runner`, `pkg/runner/argus`, `pkg/client` | `elysium/internal/transport/runner`, `.../runner/argus`, `.../client` |
| `pkg/resolver` | `elysium/internal/resolve/resolver` |
| `pkg/records` | `elysium/internal/records` |

Every tag cut before they moved has them (v0.40.0 to v0.45.0 among them); tags never change, so a
module pinned to one keeps building. The reader of the flat unit output that both Zeus and Elysium
use stays here, as `pkg/execspec/flatoutput`.

## Packages

| Package | What it holds |
| --- | --- |
| `pkg/message` | The workflow message, inline node (`EmbeddedNode`) and result types, and the JetStream message service |
| `pkg/execspec/flatoutput` | The reader of the flat unit output (`nodeId-/path[i]` keys), shared by Zeus and Elysium |
| `pkg/archive` | The result archive format a unit's output document is stored in |
| `pkg/jsonnum` | JSON decoding that keeps a number's text when a `float64` cannot hold it exactly |
| `pkg/schema`, `pkg/cel` | The schema engine (JSON, CSV, HL7 v2) and the CEL rules HL7 schemas use |
| `pkg/storage`, `pkg/fileref`, `pkg/filestore` | Blob storage, file references and the file store |
| `pkg/errors` | The error types every service classifies failures with |
| `pkg/jobs`, `platform/...` | Iris jobs and audit events |
| `pkg/sentryscrub` | The Sentry hook that keeps message content out of events |
| `pkg/pgentra` | Entra access tokens a workload uses as its Postgres password |
| `pkg/workloadidentity` | The Entra credential of an AKS workload identity, for Azure SDK clients |

## Installation

```bash
go get github.com/wehubfusion/Icarus
```

## Platform packages

`platform/...` holds the library WeHub's own services use rather than runners: it publishes
audit events and creates and updates Iris jobs. It is part of this module and released on the
same `vX.Y.Z` tags. Until v0.40.0 it was a nested module with its own `platform/vX.Y.Z` tags; a
service that required `github.com/wehubfusion/Icarus/platform` drops that requirement when it
moves to v0.40.0. See [platform/README.md](platform/README.md).

## Sentry

`pkg/sentryscrub` keeps message content out of Sentry: services pass `sentryscrub.ClientOptions`
to `sentry.Init`, and its `BeforeSend` hook removes error text, requests, users, breadcrumbs and
extra data from every event. See [pkg/sentryscrub/README.md](pkg/sentryscrub/README.md).

## Passports

`pkg/passport` reads the caller from a verified bearer token, either a Cerberus passport or an
Entra access token. It returns one `Identity` (person, organisation, passport type) and refuses a
passport from an issuer the service doesn't trust. See [pkg/passport/README.md](pkg/passport/README.md).

## Runner certificates

`pkg/svid` gives a Runner component the client certificate it presents at WeHub's internal
gateway. It reads the certificate Proxenos keeps in the Runner's vault (or a file), checks it,
reads it again as Epistates renews it, and returns a `*tls.Config` for gRPC, HTTP and NATS over
WebSocket. Behind a switch that is off by default; when on, it fails closed. See
[pkg/svid/README.md](pkg/svid/README.md).

## Postgres logins without a password

`pkg/pgentra` gets the Microsoft Entra access token a service sends as its password to Azure
Database for PostgreSQL, from its AKS workload identity. A pgx pool calls it in `BeforeConnect`, so
every new connection carries a current token. See [pkg/pgentra/README.md](pkg/pgentra/README.md).

## Schema Engine (JSON / CSV / HL7)

This repo also includes a schema engine that can parse/validate data against:

- **JSON schemas** (validation + defaults + structuring)
- **CSV schemas** (typed column schemas; input is JSON array of rows)
- **HL7 v2.x schemas** (validation only; results include `Errors`, `Warnings`, `Infos` based on mode)

See:

- `pkg/schema/README.md` for the unified API
- `pkg/schema/hl7/README.md` for HL7-specific behavior
- `examples/schema-engine/` for a runnable example

## Error handling


The SDK provides structured error handling with typed errors:

```go
import (
    sdkerrors "github.com/wehubfusion/Icarus/pkg/errors"
    "errors"
)

err := c.Messages.PublishResult(ctx, resultMsg)
if err != nil {
    // Check for specific error types using errors.As
    var appErr *sdkerrors.AppError
    if errors.As(err, &appErr) {
        switch appErr.Type {
        case sdkerrors.ValidationFailed:
            fmt.Println("Validation error:", appErr.Message)
        case sdkerrors.NotFound:
            fmt.Println("Resource not found:", appErr.Message)
        case sdkerrors.Internal:
            fmt.Println("Internal error:", appErr.Message)
        }
    }

    // Or check specific error codes
    if errors.As(err, &appErr) && appErr.Code == "NOT_CONNECTED" {
        fmt.Println("Not connected to NATS")
    }
}
```

## Message Format

Messages are strongly typed with a rich structure designed for workflow orchestration and complex messaging scenarios:

```go
type Message struct {
    // Workflow contains workflow execution information (optional)
    Workflow *Workflow `json:"workflow,omitempty"`

    // Node contains node information within a workflow (optional)
    Node *Node `json:"node,omitempty"`

    // Payload contains the message data (optional)
    Payload *Payload `json:"payload,omitempty"`

    // Output contains output destination information (optional)
    Output *Output `json:"output,omitempty"`

    // Metadata holds additional key-value pairs
    Metadata map[string]string `json:"metadata,omitempty"`

    // EmbeddedNodes contains the inline nodes executed within the parent node (optional)
    EmbeddedNodes []EmbeddedNode `json:"embeddedNodes,omitempty"`

    // Connection contains connection details for the parent node (optional)
    Connection *ConnectionDetails `json:"connection,omitempty"`

    // Schema contains schema details for the parent node (optional)
    Schema *SchemaDetails `json:"schema,omitempty"`

    // CreatedAt is the timestamp when the message was created
    CreatedAt string `json:"createdAt"`

    // UpdatedAt is the timestamp when the message was last updated
    UpdatedAt string `json:"updatedAt"`
}
```

### Message Components

- **Workflow**: Contains `WorkflowID` and `RunID` for tracking workflow executions
- **Node**: Contains `NodeID` and `Configuration` for workflow node information
- **Payload**: Contains the field mappings and, on a result, the `BlobReference` (execution ID is stored in `Metadata["execution_id"]`, plugin type in `Metadata["plugin_type"]`)
- **Output**: Contains `DestinationType` for routing information
- **Metadata**: Flexible key-value pairs for additional information
- **EmbeddedNodes**: Array of inline nodes to execute within the parent node (for unit processing). The field
  and its JSON name `embeddedNodes` keep their names, which runners on older images read
- **Connection**: Connection details (ConnectionID, Type, Config) for database/API connections
- **Schema**: Schema details (SchemaID, Name, Fields) for data validation
- **Timestamps**: RFC3339 formatted creation and update timestamps

#### Unit Processing

Messages now support **unit processing** where a parent node can contain multiple inline child nodes to be executed together. This enables atomic execution of related operations with proper field mapping between nodes.

```go
// Create a message with inline nodes (unit processing)
inlineNodes := []message.EmbeddedNode{
    {
        NodeID:         "child-node-1",
        PluginType:     "transform",
        Configuration:  []byte(`{"operation": "map"}`),
        ExecutionOrder: 1,
        FieldMappings: []message.FieldMapping{
            {
                SourceNodeID:         "parent",
                SourceEndpoint:       "/data/input",
                DestinationEndpoints: []string{"/input"},
                DataType:             "json",
            },
        },
    },
    {
        NodeID:         "child-node-2",
        PluginType:     "output",
        Configuration:  []byte(`{"destination": "database"}`),
        ExecutionOrder: 2,
    },
}

msg := message.NewWorkflowMessage("workflow-123", "run-456").
    WithNode("parent-node", nil).
    WithEmbeddedNodes(inlineNodes).
    WithConnection(&message.ConnectionDetails{
        ConnectionID: "conn-789",
        Type:         "postgres",
        Config:       []byte(`{"host": "localhost", "port": 5432}`),
    }).
    WithSchema(&message.SchemaDetails{
        SchemaID: "schema-456",
        Name:     "users",
        Fields:   []byte(`[{"name": "id", "type": "int"}]`),
    })
```

**Key Features:**
- **ExecutionOrder**: Controls the sequence of inline node execution
- **FieldMappings**: Maps data between parent and child nodes or between child nodes
- **Connection/Schema**: Shared across parent and inline nodes for consistency
- **Backward Compatible**: Messages without inline nodes work as before

### Creating Messages

```go
// Simple workflow message
msg := message.NewWorkflowMessage("workflow-123", "run-456").
    WithPayload("user-service", "User created", "user-789").
    WithMetadata("priority", "high")

// Message with node information
msg = message.NewMessage().
    WithNode("process-payment", map[string]interface{}{"amount": 100}).
    WithOutput("payment-gateway")
```

## StandardOutput Format

All nodes (parent and inline) output a standardized structure with reserved namespaces for consistent error handling and event routing.

### Output Structure

```json
{
  "_meta": {
    "status": "success|failed|skipped",
    "node_id": "node-123",
    "plugin_type": "plugin-http",
    "execution_time_ms": 150,
    "timestamp": "2024-01-15T10:30:00Z"
  },
  "_events": {
    "success": true|null,
    "error": null|true
  },
  "_error": {
    "code": "ERROR_CODE",
    "message": "Error description",
    "retryable": true|false
  },
  "result": {
    "... actual plugin output ..."
  }
}
```

### Reserved Namespaces

- **`_meta`**: Execution metadata (status, timing, node information)
- **`_events`**: Event endpoints for routing (success/error events)
- **`_error`**: Detailed error information (only present on failure)
- **`result`**: Actual plugin output result (null on error)

### Error Events

Failed nodes emit error events that can trigger error handling nodes:

```go
// Failed node output
{
  "_events": {
    "error": true  // Error event fires!
  },
  "_error": {
    "code": "HTTP_TIMEOUT",
    "message": "Request timed out",
    "retryable": true
  }
}

// Error handler field mapping
{
  "sourceEndpoint": "_events/error",
  "isEventTrigger": true
}
```

**Key Feature**: Failed nodes store their outputs in the registry, enabling:
- Error event routing to error handlers
- Access to error details for intelligent recovery
- Rich observability through error metadata

See [Error Handling Guide](../Olympus/docs/ERROR_HANDLING.md) for comprehensive patterns.

## Schema Validation and Transformation

The SDK includes a comprehensive schema package for data validation, transformation, and structuring according to JSON Schema definitions:

```go
import "github.com/wehubfusion/Icarus/pkg/schema"

// Create schema engine
engine := schema.NewEngine()

// Parse and process data with schema
result, err := engine.ProcessWithSchema(
    inputData,           // JSON data to process
    schemaDefinition,    // Schema definition (JSON)
    schema.ProcessOptions{
        ApplyDefaults: true,  // Apply default values from schema
        StructureData: false, // Restructure data to match schema
    },
)

if err != nil {
    log.Fatalf("Schema processing failed: %v", err)
}

// Access results
if result.Valid {
    processedData := result.Data
    fmt.Println("Data validated and transformed successfully")
} else {
    for _, err := range result.Errors {
        fmt.Printf("Validation error at %s: %s\n", err.Path, err.Message)
    }
}
```

### CSV Schema Support (typed CSV)

Icarus also understands the typed CSV schema format described in `Olympus/csv.md`. Provide a CSV schema (with `columnHeaders`, optional `delimiter`, and basic validation) plus a JSON array of row objects, and run them through the CSV helpers:

```go
csvSchema := []byte(`{
  "name": "User Array - v3.0",
  "delimiter": ",",
  "columnHeaders": {
    "username": { "type": "STRING", "required": true },
    "email": { "type": "STRING", "required": true, "validation": { "format": "email" } },
    "employeeno": { "type": "NUMBER", "validation": { "minimum": 0, "maximum": 999999 } }
  }
}`)

rows := []byte(`[
  {"username": "jdoe", "email": "jdoe@example.com", "employeeno": 42},
  {"username": "asmith", "email": "asmith@example.com"}
]`)

result, err := engine.ProcessCSVWithSchema(
  rows,
  csvSchema,
  schema.ProcessOptions{
    ApplyDefaults: true, // fill missing defaults
    StructureData: true, // drop columns not in schema
  },
)
```

- CSV column order from the schema is preserved in `ColumnOrder` metadata for downstream CSV emitters.
- Supported CSV column types: `STRING`, `NUMBER`, `DATE` (uses `format: "date"` validation).
- Validators reuse the same format rules (`email`, `uri`, `uuid`, `date`, `datetime`), enums, lengths, and number min/max as JSON schemas.

### HL7 v2.x Schema Validation

The schema engine includes a dedicated **HL7 v2.x** validator in `pkg/schema/hl7` that validates raw HL7 messages against JSON-based schema definitions and optional CEL custom rules.

```go
import "github.com/wehubfusion/Icarus/pkg/schema"

engine := schema.NewEngine()

result, err := engine.ProcessHL7WithSchema(
    []byte(hl7Message),    // raw HL7 v2.x message bytes
    []byte(hl7SchemaJSON), // HL7 schema definition (JSON)
    schema.ProcessOptions{
        CollectAllErrors: true,
    },
)
if err != nil {
    log.Fatalf("HL7 processing failed: %v", err)
}
// result.Errors   — ERROR-severity issues
// result.Warnings — WARNING-severity issues
// result.Infos    — INFO-severity issues
// result.Data     — original message bytes (unchanged)
for _, e := range result.Errors {
    fmt.Printf("error at %s (%s): %s\n", e.Path, e.Code, e.Message)
}
```

**Key validation layers:**

- **Structural**: segment order, required/optional/repeated groups, unexpected segments.
- **Message header**: MSH-9 message type and MSH-12 version (semantic: `"2.5"` == `"2.5.0"`).
- **Field / component**: usage (R/X/W), repetition limits, length (truncation-delimiter-aware for HL7 v2.7+), datatype format and calendar range (month-specific day count, leap-year, TZ offset).
- **Composite datatypes**: registry-driven decomposition — leaf components are validated by their own scalar types.
- **CEL custom rules**: declarative `assert`/`require`/`forbid` rules with `when` guards, scope inference per segment, and helper functions (`msg`, `valued`, `validateAs`, `toDTM`, `toNumber`, `matchesPattern`).

**Security guards:** messages larger than 10 MB or with more than 5,000 segments are rejected before parsing.

For full details on schema format, error codes, severity tables, and CEL rule authoring, see [`pkg/schema/hl7/README.md`](pkg/schema/hl7/README.md).

### Schema Types

The schema package supports the following data types:

- **STRING**: Text data with optional length, pattern, format, and enum constraints
- **NUMBER**: Numeric data with optional min/max constraints
- **BOOLEAN**: True/false values
- **OBJECT**: Nested objects with properties
- **ARRAY**: Arrays with item schema and optional length, uniqueness constraints
- **DATE**: Date values (YYYY-MM-DD format)
- **DATETIME**: DateTime values (RFC3339 format)
- **BYTE**: Base64-encoded binary data with optional decoded byte length constraints
- **UUID**: UUID values with optional `prefix` and `postfix` (e.g. `urn:uuid:...`). Missing UUID fields are auto-generated when `ApplyDefaults` is true. No validation rules (minLength, pattern, etc.) are supported for this type.
- **ANY**: Any JSON value (no validation)

### Validation Rules

Each property in a schema can have validation rules:

**String Validations:**
```json
{
  "type": "STRING",
  "validation": {
    "minLength": 3,
    "maxLength": 50,
    "pattern": "^[a-zA-Z]+$",
    "format": "email",
    "enum": ["option1", "option2"]
  }
}
```

**Number Validations:**
```json
{
  "type": "NUMBER",
  "validation": {
    "minimum": 0,
    "maximum": 100
  }
}
```

**Array Validations:**
```json
{
  "type": "ARRAY",
  "validation": {
    "minItems": 1,
    "maxItems": 10,
    "uniqueItems": true
  },
  "items": {
    "type": "STRING"
  }
}
```

**Byte Validations:**
```json
{
  "type": "BYTE",
  "validation": {
    "minLength": 100,
    "maxLength": 1048576
  }
}
```

The `BYTE` type expects base64-encoded string data. Validation rules (`minLength` and `maxLength`) apply to the decoded byte length, not the base64 string length. This allows precise control over binary data sizes for file attachments, images, certificates, and other binary content.

**Example Usage:**
```go
// Schema for file upload with size constraints
schemaJSON := `{
  "type": "OBJECT",
  "properties": {
    "filename": {
      "type": "STRING",
      "required": true
    },
    "content": {
      "type": "BYTE",
      "required": true,
      "validation": {
        "minLength": 1,
        "maxLength": 5242880
      }
    }
  }
}`

// Input data with base64-encoded file
inputData := `{
  "filename": "document.pdf",
  "content": "JVBERi0xLjQKJeLjz9MKMyAwIG9iago8PC9UeXBl..."
}`

// Validates that decoded content is between 1 byte and 5MB
result, err := engine.ProcessWithSchema(
    []byte(inputData),
    []byte(schemaJSON),
    schema.ProcessOptions{ValidateData: true},
)
```

### Supported Formats

The schema validator includes built-in format validators:

- `email`: RFC 5322 email validation
- `uri`: URI/URL validation (HTTP, HTTPS, FTP, WS, WSS)
- `uuid`: UUID v4 format validation
- `date`: ISO 8601 date format (YYYY-MM-DD)
- `datetime`: RFC3339 datetime format

You can also register custom format validators:

```go
validator := schema.NewValidator()
validator.RegisterFormat("phone", func(value string) bool {
    // Custom phone number validation logic
    return regexp.MustCompile(`^\+?[1-9]\d{1,14}$`).MatchString(value)
})
```

### Default Values

The schema engine can automatically apply default values to missing fields:

```go
// Schema with default values
schemaJSON := `{
  "type": "OBJECT",
  "properties": {
    "name": {
      "type": "STRING",
      "required": true
    },
    "country": {
      "type": "STRING",
      "default": "US"
    },
    "active": {
      "type": "BOOLEAN",
      "default": true
    }
  }
}`

// Input data missing 'country' and 'active'
inputData := `{"name": "John"}`

// Process with defaults
result, _ := engine.ProcessWithSchema(
    []byte(inputData),
    []byte(schemaJSON),
    schema.ProcessOptions{ApplyDefaults: true},
)

// Result: {"name": "John", "country": "US", "active": true}
```

### Data Structuring

The schema engine can restructure data to match the schema structure:

```go
// Flat input data
inputData := `{
  "firstName": "John",
  "lastName": "Doe",
  "email": "john@example.com"
}`

// Nested schema structure
schemaJSON := `{
  "type": "OBJECT",
  "properties": {
    "user": {
      "type": "OBJECT",
      "properties": {
        "name": {
          "type": "OBJECT",
          "properties": {
            "first": {"type": "STRING"},
            "last": {"type": "STRING"}
          }
        },
        "contact": {
          "type": "OBJECT",
          "properties": {
            "email": {"type": "STRING"}
          }
        }
      }
    }
  }
}`

// Process with structuring
result, _ := engine.ProcessWithSchema(
    []byte(inputData),
    []byte(schemaJSON),
    schema.ProcessOptions{StructureData: true},
)

// Result is restructured to match schema
```

### Field Truncation

Remove fields not defined in the schema:

```go
result, _ := engine.ProcessWithSchema(
    inputData,
    schemaDefinition,
    schema.ProcessOptions{
        TruncateFields: true,
        TruncateLevel:  0,  // 0 = all levels, 1 = first level only, etc.
    },
)
```

### Components

The schema package is organized into focused components:

- **`types.go`**: Schema structure definitions (Schema, Property, ValidationRules)
- **`parser.go`**: Schema parsing from JSON
- **`validator.go`**: Data validation against schemas
- **`transformer.go`**: Data transformation (defaults, structuring, truncation)
- **`engine.go`**: Main orchestrator coordinating all operations
- **`formats.go`**: Format validators (email, UUID, date, etc.)
- **`errors.go`**: Schema-specific error types

### Usage in Plugins

The schema package is designed to be used by Elysium plugins like `plugin-stage-data`, `plugin-json-operations`, `plugin-http-client`, and others that need schema-based validation and transformation:

```go
import (
    "github.com/wehubfusion/Icarus/pkg/schema"
)

// In your plugin activity
type StageDataActivity struct {
    schemaEngine *schema.Engine
}

func NewActivity(logger *zap.Logger) *Activity {
    return &Activity{
        schemaEngine: schema.NewEngine(),
    }
}

func (a *Activity) Execute(ctx context.Context, req *Request) (*Response, error) {
    // Fetch schema from Morpheus
    schemaDefinition := fetchSchemaFromMorpheus(req.SchemaID)
    
    // Process data with schema
    result, err := a.schemaEngine.ProcessWithSchema(
        req.InputData,
        schemaDefinition,
        schema.ProcessOptions{
            ApplyDefaults:  true,
            ValidateData:   true,
            TruncateFields: true,
        },
    )
    
    if err != nil {
        return nil, err
    }
    
    if !result.Valid {
        return &Response{
            Success: false,
            ValidationErrors: result.Errors,
        }, nil
    }
    
    return &Response{
        Success: true,
        Data:    result.Data,
    }, nil
}
```

## Requirements

- Go 1.25.1 or higher
- NATS Server 2.x or higher with JetStream enabled (required for all operations)

## Changelog

Recent entries (last 3):

- **[0.21.0] 2026-08-10** (breaking): Migration to the new `nats.go/jetstream` API.
  `Consume`-based runner, `jetstream.Msg` in `Message`, removal of
  `Publish`/`PullMessages`/`NATSMsg`/`Ping`/`Stats`. See the
  [upgrade guide](docs/upgrade-guide.md).
- **[0.10.0] 2026-05-07**: Embedded node failures now propagate correctly through
  `ProcessFailureObserver` via the new `NodeFailureError` type carrying `NodeID`,
  `PluginType`, and `Permanent bool`.
- **[0.9.0] 2026-05-03**: CSV column ordering is now controlled by the `position` field
  in the schema definition.

See [CHANGELOG.md](CHANGELOG.md) for the full history.
