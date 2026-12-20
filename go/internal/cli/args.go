package cli

import "strings"

// Interspersed moves flags before positional arguments so Go's flag package
// does not stop parsing at the first positional token.
func Interspersed(args []string, boolFlags map[string]bool) []string {
	flags := make([]string, 0, len(args))
	positionals := make([]string, 0, len(args))
	for index := 0; index < len(args); index++ {
		token := args[index]
		if token == "--" {
			positionals = append(positionals, args[index+1:]...)
			break
		}
		name, _, hasValue := strings.Cut(token, "=")
		if !strings.HasPrefix(name, "-") || name == "-" || isNegativeNumber(token) {
			positionals = append(positionals, token)
			continue
		}
		flags = append(flags, token)
		if !hasValue && !boolFlags[name] && index+1 < len(args) {
			next := args[index+1]
			if next != "--" && (!strings.HasPrefix(next, "-") || isNegativeNumber(next)) {
				flags = append(flags, next)
				index++
			}
		}
	}
	return append(flags, positionals...)
}

func isNegativeNumber(value string) bool {
	if len(value) < 2 || value[0] != '-' {
		return false
	}
	for index, char := range value[1:] {
		if char == '.' && index > 0 {
			continue
		}
		if char < '0' || char > '9' {
			return false
		}
	}
	return true
}
