package cloud

import (
	"io"

	"github.com/spf13/cobra"

	airflow "github.com/astronomer/astro-cli/airflow-client"
	"github.com/astronomer/astro-cli/astro-client-v1"
	astrov1alpha1 "github.com/astronomer/astro-cli/astro-client-v1alpha1"
)

var (
	astroCoreClient     astrov1.CoreClient
	astroCoreIamClient  astrov1.CoreClient
	platformCoreClient  astrov1.CoreClient
	astroV1Alpha1Client astrov1alpha1.CoreClient
	airflowAPIClient    airflow.Client
)

// AddCmds adds all the command initialized in this package for the cmd package to import
func AddCmds(astroPlatformCoreClient, coreClient astrov1.CoreClient, airflowClient airflow.Client, iamCoreClient astrov1.CoreClient, v1Alpha1Client astrov1alpha1.CoreClient, out io.Writer) []*cobra.Command {
	astroCoreClient = coreClient
	platformCoreClient = astroPlatformCoreClient
	astroCoreIamClient = iamCoreClient
	astroV1Alpha1Client = v1Alpha1Client
	airflowAPIClient = airflowClient
	return []*cobra.Command{
		NewDeployCmd(),
		newDeploymentRootCmd(out),
		newWorkspaceCmd(out),
		newOrganizationCmd(out),
		newDbtCmd(),
		newIDECommand(out),
		newRemoteRootCmd(),
	}
}
