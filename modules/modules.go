// Package modules registers the modules that ship with busker.
package modules

import (
	_ "github.com/henryupton/busker/modules/bus/eventbridge"
	_ "github.com/henryupton/busker/modules/bus/kinesis"
	_ "github.com/henryupton/busker/modules/bus/msk"
	_ "github.com/henryupton/busker/modules/bus/pubsub"
	_ "github.com/henryupton/busker/modules/destination/awssqs"
	_ "github.com/henryupton/busker/modules/destination/http"
	_ "github.com/henryupton/busker/modules/secret/awssecretsmanager"
	_ "github.com/henryupton/busker/modules/secret/gcpsecretmanager"
	_ "github.com/henryupton/busker/modules/source/awsiam"
	_ "github.com/henryupton/busker/modules/source/gcpserviceaccount"
)
