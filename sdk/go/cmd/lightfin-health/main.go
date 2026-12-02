// lightfin-health queries the health of one specific Lightfin command endpoint.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	lf "lightfin.example/sdk"
	sbe "lightfin.example/sdk/lightfin_sbe"
)

func main() {
	log.SetFlags(0)
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: lightfin-health <command-address:port>")
		os.Exit(2)
	}
	if err := probe(os.Args[1]); err != nil {
		log.Fatalf("%s: %v", os.Args[1], err)
	}
}

func probe(address string) error {
	client, err := lf.Dial([]string{address})
	if err != nil {
		return err
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	health, err := client.Health(ctx)
	if err != nil {
		return err
	}

	fmt.Printf("%s ready=%t poisoned=%t is_leader=%t term=%d leader_id=%d applied_through=%d committed_through=%d\n",
		address, health.Ready() == sbe.Boolean_True, health.Poisoned() == sbe.Boolean_True,
		health.IsLeader() == sbe.Boolean_True, health.Term(), health.LeaderId(),
		health.AppliedThrough(), health.CommittedThrough())
	return nil
}
