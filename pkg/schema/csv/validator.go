package csv

import (
	"fmt"

	"github.com/wehubfusion/Icarus/pkg/schema/contracts"
	"github.com/wehubfusion/Icarus/pkg/schema/json"
)

// ValidateCSVRowsWithOptions validates rows against a CSV schema. When collectAllErrors is false,
// validation stops after the first error. When true, all errors are collected.
func ValidateCSVRowsWithOptions(rows []map[string]interface{}, s *CSVSchema, collectAllErrors bool) *contracts.ValidationResult {
	if s == nil {
		return &contracts.ValidationResult{Valid: true, Errors: nil}
	}
	return validateRows(rows, s.ToObjectSchema(), collectAllErrors)
}

// validator is shared by every call, so a column's pattern is compiled once and not once per batch.
var validator = json.NewValidator()

func validateRows(rows []map[string]interface{}, objSchema *json.Schema, collectAllErrors bool) *contracts.ValidationResult {
	var allErrs []contracts.ValidationError
	for i, row := range rows {
		if !collectAllErrors && len(allErrs) > 0 {
			break
		}
		// Most rows are valid, and only an error needs the row's own path.
		if validator.ValidateWithRootPath(row, objSchema, "", false).Valid {
			continue
		}
		res := validator.ValidateWithRootPath(row, objSchema, fmt.Sprintf("rows[%d]", i), true)
		allErrs = append(allErrs, res.Errors...)
	}
	return &contracts.ValidationResult{
		Valid:  len(allErrs) == 0,
		Errors: allErrs,
	}
}

// ValidateCSVRows validates a JSON array of row objects against a CSV schema (collects all errors; backward compatible).
func ValidateCSVRows(rows []map[string]interface{}, s *CSVSchema) *contracts.ValidationResult {
	return ValidateCSVRowsWithOptions(rows, s, true)
}
