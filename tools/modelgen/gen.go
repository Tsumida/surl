package main

import (
	"gorm.io/driver/mysql"
	"gorm.io/gen"
	"gorm.io/gorm"
)

func main() {
	// Hardcoded DSN for local dev. Keep it in sync with docker-compose.yaml.
	const dsn = "root:helloworld@tcp(192.168.0.120:3306)/surl?charset=utf8mb4&parseTime=True&loc=Local"
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		panic(err)
	}

	// Follow the official GORM Gen "main.go" template.
	// https://gorm.io/zh_CN/gen/index.html#%E5%BF%AB%E9%80%9F%E5%85%A5%E9%97%A8
	g := gen.NewGenerator(gen.Config{
		OutPath:      "../../gen/model/query",
		ModelPkgPath: "../../gen/model",
		// Mode:         gen.WithoutContext,
		// Ensure MySQL unsigned columns use unsigned Go types (e.g. bigint unsigned -> uint64).
		FieldSignable:    true,
		FieldCoverable:   true,
		FieldWithTypeTag: true,
	})
	g.UseDB(db)

	// g.WithDataTypeMap(map[string]func(columnType gorm.ColumnType) (dataType string){
	// 	"decimal": func(columnType gorm.ColumnType) (dataType string) {
	// 		return "decimal.Decimal"
	// 	},
	// })

	// Generate models and query helpers for all tables in the schema.
	g.ApplyBasic(g.GenerateAllTable()...)
	g.Execute()
}
