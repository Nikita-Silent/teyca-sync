package handover

import "time"

// SetPythonWait укорачивает ожидание пульса Python для внешних тестов пакета.
func SetPythonWait(wait, poll time.Duration) (restore func()) {
	w, p := pythonWait, pythonPoll
	pythonWait, pythonPoll = wait, poll
	return func() { pythonWait, pythonPoll = w, p }
}
