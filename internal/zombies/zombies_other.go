//go:build !linux

package zombies

func children(parent int) (int, error) { return childrenPS(parent) }
