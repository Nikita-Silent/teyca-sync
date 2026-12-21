package handover

import "time"

// SetPythonWait задаёт порог тишины и ожидание Python для внешних тестов пакета.
func SetPythonWait(quiet, wait, poll time.Duration) (restore func()) {
	q, w, p := pythonQuiet, pythonWait, pythonPoll
	pythonQuiet, pythonWait, pythonPoll = quiet, wait, poll
	return func() { pythonQuiet, pythonWait, pythonPoll = q, w, p }
}
