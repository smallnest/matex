package validate

import "strings"

// messages holds the default text of every rule, worded as Laravel words
// them. A rule name may carry a field-kind suffix ("max.string", "max.numeric",
// "max.array"); lookup falls back to the plain key.
var messages = map[string]string{
	"required":        "The :attribute field is required.",
	"string":          "The :attribute field must be a string.",
	"integer":         "The :attribute field must be an integer.",
	"numeric":         "The :attribute field must be a number.",
	"boolean":         "The :attribute field must be true or false.",
	"array":           "The :attribute field must be an array.",
	"list":            "The :attribute field must be an array.",
	"object":          "The :attribute field must be an object.",
	"invalid":         "The :attribute field is invalid.",
	"email":           "The :attribute field must be a valid email address.",
	"url":             "The :attribute field must be a valid URL.",
	"uuid":            "The :attribute field must be a valid UUID.",
	"alpha":           "The :attribute field must only contain letters.",
	"alpha_num":       "The :attribute field must only contain letters and numbers.",
	"digits":          "The :attribute field must be :digits digits.",
	"in":              "The selected :attribute is invalid.",
	"ip":              "The :attribute field must be a valid IP address.",
	"ipv4":            "The :attribute field must be a valid IPv4 address.",
	"date":            "The :attribute field must be a valid date.",
	"date_time":       "The :attribute field must be a valid date.",
	"regex":           "The :attribute field format is invalid.",
	"regexp":          "The :attribute field format is invalid.",
	"contains":        "The :attribute field must contain :value.",
	"starts_with":     "The :attribute field must start with :value.",
	"ends_with":       "The :attribute field must end with :value.",
	"same":            "The :attribute field must match :other.",
	"custom":          "The :attribute field is invalid.",
	"max":             "The :attribute field must not be greater than :max.",
	"max.string":      "The :attribute field must not be greater than :max characters.",
	"max.numeric":     "The :attribute field must not be greater than :max.",
	"max.array":       "The :attribute field must not have more than :max items.",
	"min.string":      "The :attribute field must be at least :min characters.",
	"min.numeric":     "The :attribute field must be at least :min.",
	"min.array":       "The :attribute field must have at least :min items.",
	"size":            "The :attribute field must have the correct size.",
	"size.string":     "The :attribute field must be :size characters.",
	"size.numeric":    "The :attribute field must be :size.",
	"size.array":      "The :attribute field must contain :size items.",
	"between":         "The :attribute field is invalid.",
	"between.string":  "The :attribute field must be between :min and :max characters.",
	"between.numeric": "The :attribute field must be between :min and :max.",
	"between.array":   "The :attribute field must have between :min and :max items.",
}

// renderMessage fills a message template. The attribute keeps its JSON name
// as is; Laravel's humanizing would rewrite keys such as "author.name".
func renderMessage(tmpl, attribute string, replace map[string]string) string {
	s := strings.ReplaceAll(tmpl, ":attribute", attribute)
	for k, v := range replace {
		s = strings.ReplaceAll(s, ":"+k, v)
	}
	return s
}
