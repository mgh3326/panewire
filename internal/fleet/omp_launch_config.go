package fleet

import "os"

// ompLaunchOverlay returns the --config overlay text for an omp pane, or "" when
// the pane gets none. Next-message predictions are off for every pane except a
// director, because a ghost prediction reads as a draft. The nested
// composer.predictions form is required: omp ignores the dotted form.
func ompLaunchOverlay(role, purpose string) string {
	extended := role == "reviewer" || role == "consult"
	if purpose == "director" && !extended {
		return ""
	}
	text := ""
	if extended {
		text = "extendedContext: true\n"
	}
	if purpose != "director" {
		text += "composer:\n  predictions: false\n"
	}
	return text
}

func writeOMPLaunchConfigOverlay(text string) (string, error) {
	file, err := os.CreateTemp("", "panewire-omp-config-*.yml")
	if err != nil {
		return "", err
	}
	path := file.Name()
	remove := func() {
		_ = os.Remove(path)
	}
	if _, err := file.WriteString(text); err != nil {
		_ = file.Close()
		remove()
		return "", err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		remove()
		return "", err
	}
	if err := file.Close(); err != nil {
		remove()
		return "", err
	}
	return path, nil
}
