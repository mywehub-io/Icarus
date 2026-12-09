package passports

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/wehubfusion/Icarus/platform/passports/cerberuswire"
)

type wireField struct {
	name    string
	number  protoreflect.FieldNumber
	kind    protoreflect.Kind
	message string
}

// cerberusFields is copied by hand from protos/services/cerberus/cerberus.proto (PassportService).
// A change there must be made here and in proto/cerberuswire/v1/cerberuswire.proto together.
var cerberusFields = map[string][]wireField{
	"IssueMaintenancePassportRequest":  {{"purpose", 1, protoreflect.StringKind, ""}},
	"IssueMaintenancePassportResponse": {{"passport", 1, protoreflect.MessageKind, "Passport"}},
	"IssueJobPassportRequest":          {{"job_id", 1, protoreflect.StringKind, ""}},
	"IssueJobPassportResponse":         {{"passport", 1, protoreflect.MessageKind, "Passport"}},
	"Passport": {
		{"token", 1, protoreflect.StringKind, ""},
		{"expires_at", 2, protoreflect.MessageKind, "google.protobuf.Timestamp"},
		{"id", 3, protoreflect.StringKind, ""},
		{"type", 4, protoreflect.EnumKind, ""},
	},
}

var cerberusPassportTypes = map[string]protoreflect.EnumNumber{
	"PASSPORT_TYPE_UNSPECIFIED": 0,
	"PASSPORT_TYPE_MAINTENANCE": 1,
	"PASSPORT_TYPE_REQUEST":     2,
	"PASSPORT_TYPE_JOB":         3,
	"PASSPORT_TYPE_RUN":         4,
}

func TestWireMessagesMatchCerberus(t *testing.T) {
	file := cerberuswire.File_cerberuswire_v1_cerberuswire_proto
	assert.Equal(t, protoreflect.FullName("wehub.platform.cerberuswire.v1"), file.Package())
	msgs := file.Messages()
	assert.Equal(t, len(cerberusFields), msgs.Len())
	for name, want := range cerberusFields {
		md := msgs.ByName(protoreflect.Name(name))
		require.NotNil(t, md, name)
		require.Equal(t, len(want), md.Fields().Len(), name)
		for _, w := range want {
			fd := md.Fields().ByName(protoreflect.Name(w.name))
			require.NotNil(t, fd, "%s.%s", name, w.name)
			assert.Equal(t, w.number, fd.Number(), "%s.%s", name, w.name)
			assert.Equal(t, w.kind, fd.Kind(), "%s.%s", name, w.name)
			if w.message != "" {
				got := string(fd.Message().FullName())
				if fd.Message().ParentFile() == file {
					got = string(fd.Message().Name())
				}
				assert.Equal(t, w.message, got, "%s.%s", name, w.name)
			}
		}
	}
	values := file.Enums().ByName("PassportType").Values()
	assert.Equal(t, len(cerberusPassportTypes), values.Len())
	for name, num := range cerberusPassportTypes {
		v := values.ByName(protoreflect.Name(name))
		require.NotNil(t, v, name)
		assert.Equal(t, num, v.Number(), name)
	}
}

func TestMethodNamesAreGolden(t *testing.T) {
	assert.Equal(t, "/cerberus.PassportService/IssueJobPassport", MethodIssueJobPassport)
	assert.Equal(t, "/cerberus.PassportService/IssueMaintenancePassport", MethodIssueMaintenancePassport)
}
