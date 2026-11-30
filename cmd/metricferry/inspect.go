package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"metricferry/sampler"
	"metricferry/service"
)

func inspect(args []string) error {
	fs := flag.NewFlagSet("inspect", flag.ContinueOnError)
	dataDir := fs.String("data-dir", "./var/metricferry", "persistent data directory")
	if err := fs.Parse(args); err != nil {
		return err
	}
	svc, err := service.Open(service.DefaultConfig(*dataDir))
	if err != nil {
		return err
	}
	defer svc.Close()
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(svc.Diagnostics())
}

func repairLog(args []string) error {
	fs := flag.NewFlagSet("repair-log", flag.ContinueOnError)
	dataDir := fs.String("data-dir", "./var/metricferry", "persistent data directory")
	confirm := fs.Bool("confirm", false, "truncate only the invalid tail")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if !*confirm {
		return fmt.Errorf("repair-log requires --confirm after the corrupt tail has been recorded")
	}
	offset, err := sampler.RepairFrameLog(filepath.Join(*dataDir, "samples.mfr"))
	if err != nil {
		return err
	}
	fmt.Printf("log repaired at valid offset %d\n", offset)
	return nil
}
