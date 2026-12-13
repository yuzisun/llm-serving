// Command llm-serving-epp is the stock llm-d-router EPP runner plus this repo's plugins.
package main

import (
	"os"

	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/llm-d/llm-d-router/cmd/epp/runner"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"

	"github.com/yuzisun/llm-serving/epp-plugin/blch"
	"github.com/yuzisun/llm-serving/epp-plugin/kvsticky"
	"github.com/yuzisun/llm-serving/epp-plugin/probe"
)

// registerPlugins adds this repo's plugins to the framework registry.
func registerPlugins() {
	fwkplugin.Register(probe.Type, fwkplugin.StabilityBeta, probe.Factory)
	fwkplugin.Register(blch.Type, fwkplugin.StabilityBeta, blch.Factory)
	fwkplugin.Register(kvsticky.Type, fwkplugin.StabilityBeta, kvsticky.Factory)
}

func main() {
	registerPlugins()
	if err := runner.NewRunner().WithExecutableName("llm-serving-epp").Run(ctrl.SetupSignalHandler()); err != nil {
		os.Exit(1)
	}
}
