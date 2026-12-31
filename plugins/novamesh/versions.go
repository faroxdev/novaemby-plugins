package main

import "strings"

func splitWords(s string) []string {
	return strings.Fields(strings.NewReplacer(",", " ", "，", " ", "、", " ").Replace(s))
}
