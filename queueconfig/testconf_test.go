package queueconfig

// testQueueID - ID очереди в тестах настроек.
const testQueueID = 12345

// testConf - OnlineConf для тестов настроек: строковые значения по путям. Остальные методы интерфейса
// тестам не нужны: встроенный интерфейс - nil, их вызов паникует.
type testConf struct {
	OnlineConf

	values map[string]string
}

func (tc testConf) GetStringIfExists(confPath string) (string, bool) {
	value, ok := tc.values[confPath]

	return value, ok
}

// newTestConfig возвращает конфиг с глобальными настройками global (/tp/go) и настройками инстанса
// instance (/tp/go/$InstanceName, в т.ч. настройки очередей - /<queue_id>/...).
func newTestConfig(global, instance map[string]string) *Config {
	return &Config{
		global:   testConf{values: global},
		instance: testConf{values: instance},
	}
}
