// Команда jetdb применяет миграции к локальной базе Compose для генерации Jet.
package main

import (
	"log"

	"github.com/overmindv/parker"
)

// Адрес соответствует compose.jet.yaml. JET_DATABASE_DSN используется только для чтения схемы.
const fixtureDSN = "postgres://media_jet_test@127.0.0.1:55444/media_jet_test?sslmode=disable"

func main() {
	if err := parker.RunMigrate("migrations", fixtureDSN, "up"); err != nil {
		log.Fatal(err)
	}
}
