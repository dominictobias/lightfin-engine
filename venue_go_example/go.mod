module lightfin.example/venue

go 1.26

require lightfin.example/sdk v0.0.0

require (
	go.etcd.io/bbolt v1.5.0 // indirect
	golang.org/x/sys v0.45.0 // indirect
)

replace lightfin.example/sdk => ../sdk/go
