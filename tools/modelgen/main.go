package main

import (
	"fmt"
	"os"

	"gorm.io/driver/mysql"
	"gorm.io/gen"
	"gorm.io/gorm"
)

func main() {
	dsn := fmt.Sprintf(
		"%s:%s@tcp(%s:%s)/%s?charset=utf8mb4&parseTime=True&loc=UTC",
		getEnv("MYSQL_USER", "root"),
		getEnv("MYSQL_PASSWORD", "helloworld"),
		getEnv("MYSQL_HOST", "127.0.0.1"),
		getEnv("MYSQL_PORT", "3306"),
		getEnv("MYSQL_DATABASE", "surl"),
	)

	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		panic(err)
	}

	g := gen.NewGenerator(gen.Config{
		OutPath:      "../../internal/store/mysql/query",
		ModelPkgPath: "github.com/tsumida/surl/internal/store/mysql/model",
		Mode:         gen.WithDefaultQuery | gen.WithQueryInterface,
	})

	g.UseDB(db)
	g.ApplyBasic(g.GenerateAllTable()...)
	g.Execute()
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
