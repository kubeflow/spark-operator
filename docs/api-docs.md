<p>Packages:</p>
<ul>
<li>
<a href="#sparkoperator.k8s.io%2fv1alpha1">sparkoperator.k8s.io/v1alpha1</a>
</li>
<li>
<a href="#sparkoperator.k8s.io%2fv1beta2">sparkoperator.k8s.io/v1beta2</a>
</li>
</ul>
<h2 id="sparkoperator.k8s.io/v1alpha1">sparkoperator.k8s.io/v1alpha1</h2>
<div>
<p>Package v1alpha1 is the v1alpha1 version of the API.</p>
<p>SparkConnect uses the sparkoperator.k8s.io/v1alpha1 API. An alpha API can
change in a future release.</p>
</div>
Resource Types:
<ul><li>
<a href="#sparkoperator.k8s.io/v1alpha1.SparkConnect">SparkConnect</a>
</li></ul>
<h3 id="sparkoperator.k8s.io/v1alpha1.SparkConnect">SparkConnect
</h3>
<div>
<p>SparkConnect is the Schema for the sparkconnections API.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>apiVersion</code><br/>
string</td>
<td>
<code>
sparkoperator.k8s.io/v1alpha1
</code>
</td>
</tr>
<tr>
<td>
<code>kind</code><br/>
string
</td>
<td><code>SparkConnect</code></td>
</tr>
<tr>
<td>
<code>metadata</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#objectmeta-v1-meta">
Kubernetes meta/v1.ObjectMeta
</a>
</em>
</td>
<td>
Refer to the Kubernetes API documentation for the fields of the
<code>metadata</code> field.
</td>
</tr>
<tr>
<td>
<code>spec</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1alpha1.SparkConnectSpec">
SparkConnectSpec
</a>
</em>
</td>
<td>
<br/>
<br/>
<table>
<tr>
<td>
<code>sparkVersion</code><br/>
<em>
string
</em>
</td>
<td>
<p>SparkVersion is the version of Spark the spark connect use.</p>
</td>
</tr>
<tr>
<td>
<code>image</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Image is the container image for the driver, executor, and init-container. Any custom container images for the
driver, executor, or init-container takes precedence over this.</p>
</td>
</tr>
<tr>
<td>
<code>hadoopConf</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>HadoopConf carries user-specified Hadoop configuration properties as they would use the &ldquo;&ndash;conf&rdquo; option
in spark-submit. The SparkApplication controller automatically adds prefix &ldquo;spark.hadoop.&rdquo; to Hadoop
configuration properties.</p>
</td>
</tr>
<tr>
<td>
<code>sparkConf</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>SparkConf carries user-specified Spark configuration properties as they would use the &ldquo;&ndash;conf&rdquo; option in
spark-submit.</p>
</td>
</tr>
<tr>
<td>
<code>deps</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1alpha1.Dependencies">
Dependencies
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Deps captures all possible types of dependencies of a Spark Connect server.</p>
</td>
</tr>
<tr>
<td>
<code>server</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1alpha1.ServerSpec">
ServerSpec
</a>
</em>
</td>
<td>
<p>Server is the Spark connect server specification.</p>
</td>
</tr>
<tr>
<td>
<code>executor</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1alpha1.ExecutorSpec">
ExecutorSpec
</a>
</em>
</td>
<td>
<p>Executor is the Spark executor specification.</p>
</td>
</tr>
<tr>
<td>
<code>dynamicAllocation</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1alpha1.DynamicAllocation">
DynamicAllocation
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>DynamicAllocation configures dynamic allocation that becomes available for the Kubernetes
scheduler backend since Spark 3.0.</p>
</td>
</tr>
</table>
</td>
</tr>
<tr>
<td>
<code>status</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1alpha1.SparkConnectStatus">
SparkConnectStatus
</a>
</em>
</td>
<td>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1alpha1.Dependencies">Dependencies
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1alpha1.SparkConnectSpec">SparkConnectSpec</a>)
</p>
<div>
<p>Dependencies specifies the Maven dependencies of a Spark Connect server.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>jars</code><br/>
<em>
[]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Jars is a list of JAR files the Spark Connect server depends on.</p>
</td>
</tr>
<tr>
<td>
<code>packages</code><br/>
<em>
[]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Packages is a list of maven coordinates of jars to include on the driver and executor
classpaths. This will search the local maven repo, then maven central and any additional
remote repositories given by the &ldquo;repositories&rdquo; option.
Each package should be of the form &ldquo;groupId:artifactId:version&rdquo;.</p>
</td>
</tr>
<tr>
<td>
<code>excludePackages</code><br/>
<em>
[]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ExcludePackages is a list of &ldquo;groupId:artifactId&rdquo;, to exclude while resolving the
dependencies provided in Packages to avoid dependency conflicts.</p>
</td>
</tr>
<tr>
<td>
<code>repositories</code><br/>
<em>
[]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Repositories is a list of additional remote repositories to search for the maven coordinate
given with the &ldquo;packages&rdquo; option.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1alpha1.DeployMode">DeployMode
(<code>string</code> alias)</h3>
<div>
<p>DeployMode describes the type of deployment of a Spark application.</p>
</div>
<table>
<thead>
<tr>
<th>Value</th>
<th>Description</th>
</tr>
</thead>
<tbody><tr><td><p>&#34;client&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;cluster&#34;</p></td>
<td></td>
</tr></tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1alpha1.DriverState">DriverState
(<code>string</code> alias)</h3>
<div>
<p>DriverState tells the current state of a spark driver.</p>
</div>
<table>
<thead>
<tr>
<th>Value</th>
<th>Description</th>
</tr>
</thead>
<tbody><tr><td><p>&#34;COMPLETED&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;FAILED&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;PENDING&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;RUNNING&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;UNKNOWN&#34;</p></td>
<td></td>
</tr></tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1alpha1.DynamicAllocation">DynamicAllocation
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1alpha1.SparkConnectSpec">SparkConnectSpec</a>)
</p>
<div>
<p>DynamicAllocation contains configuration options for dynamic allocation.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>enabled</code><br/>
<em>
bool
</em>
</td>
<td>
<em>(Optional)</em>
<p>Enabled controls whether dynamic allocation is enabled or not.</p>
</td>
</tr>
<tr>
<td>
<code>initialExecutors</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>InitialExecutors is the initial number of executors to request. If .spec.executor.instances
is also set, the initial number of executors is set to the bigger of that and this option.</p>
</td>
</tr>
<tr>
<td>
<code>minExecutors</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>MinExecutors is the lower bound for the number of executors if dynamic allocation is enabled.</p>
</td>
</tr>
<tr>
<td>
<code>maxExecutors</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>MaxExecutors is the upper bound for the number of executors if dynamic allocation is enabled.</p>
</td>
</tr>
<tr>
<td>
<code>shuffleTrackingEnabled</code><br/>
<em>
bool
</em>
</td>
<td>
<em>(Optional)</em>
<p>ShuffleTrackingEnabled enables shuffle file tracking for executors, which allows dynamic allocation without
the need for an external shuffle service. This option will try to keep alive executors that are storing
shuffle data for active jobs. If external shuffle service is enabled, set ShuffleTrackingEnabled to false.
ShuffleTrackingEnabled is true by default if dynamicAllocation.enabled is true.</p>
</td>
</tr>
<tr>
<td>
<code>shuffleTrackingTimeout</code><br/>
<em>
int64
</em>
</td>
<td>
<em>(Optional)</em>
<p>ShuffleTrackingTimeout controls the timeout in milliseconds for executors that are holding
shuffle data if shuffle tracking is enabled (true by default if dynamic allocation is enabled).</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1alpha1.ExecutorSpec">ExecutorSpec
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1alpha1.SparkConnectSpec">SparkConnectSpec</a>)
</p>
<div>
<p>ExecutorSpec is specification of the executor.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>SparkPodSpec</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1alpha1.SparkPodSpec">
SparkPodSpec
</a>
</em>
</td>
<td>
<p>
(Members of <code>SparkPodSpec</code> are embedded into this type.)
</p>
</td>
</tr>
<tr>
<td>
<code>instances</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>Instances is the number of executor instances.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1alpha1.ExecutorState">ExecutorState
(<code>string</code> alias)</h3>
<div>
<p>ExecutorState tells the current state of an executor.</p>
</div>
<table>
<thead>
<tr>
<th>Value</th>
<th>Description</th>
</tr>
</thead>
<tbody><tr><td><p>&#34;COMPLETED&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;FAILED&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;PENDING&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;RUNNING&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;UNKNOWN&#34;</p></td>
<td></td>
</tr></tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1alpha1.GPUSpec">GPUSpec
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1alpha1.SparkPodSpec">SparkPodSpec</a>)
</p>
<div>
<p>GPUSpec defines the GPU resources requested for a Spark Connect server or executor pod.</p>
<p>Name must be a Kubernetes extended resource name of the form
&ldquo;<vendor-domain>/gpu&rdquo;, for example &ldquo;nvidia.com/gpu&rdquo; or &ldquo;amd.com/gpu&rdquo;.
The vendor domain is passed to Spark as
spark.{driver,executor}.resource.gpu.vendor, and the quantity as
spark.{driver,executor}.resource.gpu.amount. GPU resource names whose
suffix is not &ldquo;gpu&rdquo; (for example MIG profiles) are not supported by this
field; configure them through the pod template and sparkConf instead.</p>
<p>Setting a GPU does not configure GPU discovery. A discovery script or
discovery plugin must be provided through sparkConf for Spark to start.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>name</code><br/>
<em>
string
</em>
</td>
<td>
<p>Name is the Kubernetes GPU resource name, such as nvidia.com/gpu or amd.com/gpu.
The vendor domain is used for Spark&rsquo;s GPU resource vendor configuration.</p>
</td>
</tr>
<tr>
<td>
<code>quantity</code><br/>
<em>
int64
</em>
</td>
<td>
<p>Quantity is the number of GPUs to request for each pod.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1alpha1.ServerSpec">ServerSpec
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1alpha1.SparkConnectSpec">SparkConnectSpec</a>)
</p>
<div>
<p>ServerSpec is specification of the Spark connect server.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>SparkPodSpec</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1alpha1.SparkPodSpec">
SparkPodSpec
</a>
</em>
</td>
<td>
<p>
(Members of <code>SparkPodSpec</code> are embedded into this type.)
</p>
</td>
</tr>
<tr>
<td>
<code>service</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#service-v1-core">
Kubernetes core/v1.Service
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Service exposes the Spark connect server.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1alpha1.SparkConnectConditionReason">SparkConnectConditionReason
(<code>string</code> alias)</h3>
<div>
<p>SparkConnectConditionReason represents the reason of SparkConnect conditions.</p>
</div>
<table>
<thead>
<tr>
<th>Value</th>
<th>Description</th>
</tr>
</thead>
<tbody><tr><td><p>&#34;ServerPodNotReady&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;ServerPodReady&#34;</p></td>
<td></td>
</tr></tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1alpha1.SparkConnectConditionType">SparkConnectConditionType
(<code>string</code> alias)</h3>
<div>
<p>SparkConnectConditionType represents the condition types of the SparkConnect.</p>
</div>
<table>
<thead>
<tr>
<th>Value</th>
<th>Description</th>
</tr>
</thead>
<tbody><tr><td><p>&#34;ServerPodReady&#34;</p></td>
<td></td>
</tr></tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1alpha1.SparkConnectServerStatus">SparkConnectServerStatus
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1alpha1.SparkConnectStatus">SparkConnectStatus</a>)
</p>
<div>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>podName</code><br/>
<em>
string
</em>
</td>
<td>
<p>PodName is the name of the pod that is running the Spark Connect server.</p>
</td>
</tr>
<tr>
<td>
<code>podIp</code><br/>
<em>
string
</em>
</td>
<td>
<p>PodIP is the IP address of the pod that is running the Spark Connect server.</p>
</td>
</tr>
<tr>
<td>
<code>serviceName</code><br/>
<em>
string
</em>
</td>
<td>
<p>ServiceName is the name of the service that is exposing the Spark Connect server.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1alpha1.SparkConnectSpec">SparkConnectSpec
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1alpha1.SparkConnect">SparkConnect</a>)
</p>
<div>
<p>SparkConnectSpec defines the desired state of SparkConnect.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>sparkVersion</code><br/>
<em>
string
</em>
</td>
<td>
<p>SparkVersion is the version of Spark the spark connect use.</p>
</td>
</tr>
<tr>
<td>
<code>image</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Image is the container image for the driver, executor, and init-container. Any custom container images for the
driver, executor, or init-container takes precedence over this.</p>
</td>
</tr>
<tr>
<td>
<code>hadoopConf</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>HadoopConf carries user-specified Hadoop configuration properties as they would use the &ldquo;&ndash;conf&rdquo; option
in spark-submit. The SparkApplication controller automatically adds prefix &ldquo;spark.hadoop.&rdquo; to Hadoop
configuration properties.</p>
</td>
</tr>
<tr>
<td>
<code>sparkConf</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>SparkConf carries user-specified Spark configuration properties as they would use the &ldquo;&ndash;conf&rdquo; option in
spark-submit.</p>
</td>
</tr>
<tr>
<td>
<code>deps</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1alpha1.Dependencies">
Dependencies
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Deps captures all possible types of dependencies of a Spark Connect server.</p>
</td>
</tr>
<tr>
<td>
<code>server</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1alpha1.ServerSpec">
ServerSpec
</a>
</em>
</td>
<td>
<p>Server is the Spark connect server specification.</p>
</td>
</tr>
<tr>
<td>
<code>executor</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1alpha1.ExecutorSpec">
ExecutorSpec
</a>
</em>
</td>
<td>
<p>Executor is the Spark executor specification.</p>
</td>
</tr>
<tr>
<td>
<code>dynamicAllocation</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1alpha1.DynamicAllocation">
DynamicAllocation
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>DynamicAllocation configures dynamic allocation that becomes available for the Kubernetes
scheduler backend since Spark 3.0.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1alpha1.SparkConnectState">SparkConnectState
(<code>string</code> alias)</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1alpha1.SparkConnectStatus">SparkConnectStatus</a>)
</p>
<div>
<p>SparkConnectState represents the current state of the SparkConnect.</p>
</div>
<table>
<thead>
<tr>
<th>Value</th>
<th>Description</th>
</tr>
</thead>
<tbody><tr><td><p>&#34;Failed&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;NotReady&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;Provisioning&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;Ready&#34;</p></td>
<td></td>
</tr></tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1alpha1.SparkConnectStatus">SparkConnectStatus
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1alpha1.SparkConnect">SparkConnect</a>)
</p>
<div>
<p>SparkConnectStatus defines the observed state of SparkConnect.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>conditions</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#condition-v1-meta">
[]Kubernetes meta/v1.Condition
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Represents the latest available observations of a SparkConnect&rsquo;s current state.</p>
</td>
</tr>
<tr>
<td>
<code>state</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1alpha1.SparkConnectState">
SparkConnectState
</a>
</em>
</td>
<td>
<p>State represents the current state of the SparkConnect.</p>
</td>
</tr>
<tr>
<td>
<code>server</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1alpha1.SparkConnectServerStatus">
SparkConnectServerStatus
</a>
</em>
</td>
<td>
<p>Server represents the current state of the SparkConnect server.</p>
</td>
</tr>
<tr>
<td>
<code>executors</code><br/>
<em>
map[string]int
</em>
</td>
<td>
<p>Executors represents the current state of the SparkConnect executors.</p>
</td>
</tr>
<tr>
<td>
<code>startTime</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#time-v1-meta">
Kubernetes meta/v1.Time
</a>
</em>
</td>
<td>
<p>StartTime is the time at which the SparkConnect controller started processing the SparkConnect.</p>
</td>
</tr>
<tr>
<td>
<code>lastUpdateTime</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#time-v1-meta">
Kubernetes meta/v1.Time
</a>
</em>
</td>
<td>
<p>LastUpdateTime is the time at which the SparkConnect controller last updated the SparkConnect.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1alpha1.SparkPodSpec">SparkPodSpec
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1alpha1.ExecutorSpec">ExecutorSpec</a>, <a href="#sparkoperator.k8s.io/v1alpha1.ServerSpec">ServerSpec</a>)
</p>
<div>
<p>SparkPodSpec defines common things that can be customized for a Spark driver or executor pod.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>cores</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>Cores is a shorthand for coreRequest on the server, and maps to <code>spark.executor.cores</code> for executors.</p>
</td>
</tr>
<tr>
<td>
<code>coreRequest</code><br/>
<em>
k8s.io/apimachinery/pkg/api/resource.Quantity
</em>
</td>
<td>
<em>(Optional)</em>
<p>CoreRequest is the physical CPU core request for the pod.</p>
</td>
</tr>
<tr>
<td>
<code>coreLimit</code><br/>
<em>
k8s.io/apimachinery/pkg/api/resource.Quantity
</em>
</td>
<td>
<em>(Optional)</em>
<p>CoreLimit is the physical CPU core limit for the pod.</p>
</td>
</tr>
<tr>
<td>
<code>memory</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Memory is the amount of memory to request for the pod.</p>
</td>
</tr>
<tr>
<td>
<code>gpu</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1alpha1.GPUSpec">
GPUSpec
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>GPU specifies GPU resources for the pod and Spark resource scheduler.
GPU discovery and per-task resource settings are configured through SparkConf.</p>
</td>
</tr>
<tr>
<td>
<code>template</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#podtemplatespec-v1-core">
Kubernetes core/v1.PodTemplateSpec
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Template is a pod template that can be used to define the driver or executor pod configurations that Spark configurations do not support.
Spark version &gt;= 3.0.0 is required.
Ref: <a href="https://spark.apache.org/docs/latest/running-on-kubernetes.html#pod-template">https://spark.apache.org/docs/latest/running-on-kubernetes.html#pod-template</a>.</p>
</td>
</tr>
</tbody>
</table>
<hr/>
<h2 id="sparkoperator.k8s.io/v1beta2">sparkoperator.k8s.io/v1beta2</h2>
<div>
<p>Package v1beta2 is the v1beta2 version of the API.</p>
</div>
Resource Types:
<ul><li>
<a href="#sparkoperator.k8s.io/v1beta2.ScheduledSparkApplication">ScheduledSparkApplication</a>
</li><li>
<a href="#sparkoperator.k8s.io/v1beta2.SparkApplication">SparkApplication</a>
</li></ul>
<h3 id="sparkoperator.k8s.io/v1beta2.ScheduledSparkApplication">ScheduledSparkApplication
</h3>
<div>
<p>ScheduledSparkApplication is the Schema for the scheduledsparkapplications API.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>apiVersion</code><br/>
string</td>
<td>
<code>
sparkoperator.k8s.io/v1beta2
</code>
</td>
</tr>
<tr>
<td>
<code>kind</code><br/>
string
</td>
<td><code>ScheduledSparkApplication</code></td>
</tr>
<tr>
<td>
<code>metadata</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#objectmeta-v1-meta">
Kubernetes meta/v1.ObjectMeta
</a>
</em>
</td>
<td>
Refer to the Kubernetes API documentation for the fields of the
<code>metadata</code> field.
</td>
</tr>
<tr>
<td>
<code>spec</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.ScheduledSparkApplicationSpec">
ScheduledSparkApplicationSpec
</a>
</em>
</td>
<td>
<br/>
<br/>
<table>
<tr>
<td>
<code>schedule</code><br/>
<em>
string
</em>
</td>
<td>
<p>Schedule is a cron schedule on which the application should run.</p>
</td>
</tr>
<tr>
<td>
<code>timeZone</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>TimeZone is the time zone in which the cron schedule will be interpreted in.
This value is passed to time.LoadLocation, so it must be either &ldquo;Local&rdquo;, &ldquo;UTC&rdquo;,
or a valid IANA location name e.g. &ldquo;America/New_York&rdquo;.
Defaults to &ldquo;Local&rdquo;.</p>
</td>
</tr>
<tr>
<td>
<code>template</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationSpec">
SparkApplicationSpec
</a>
</em>
</td>
<td>
<p>Template is a template from which SparkApplication instances can be created.</p>
</td>
</tr>
<tr>
<td>
<code>suspend</code><br/>
<em>
bool
</em>
</td>
<td>
<em>(Optional)</em>
<p>Suspend is a flag telling the controller to suspend subsequent runs of the application if set to true.
Defaults to false.</p>
</td>
</tr>
<tr>
<td>
<code>concurrencyPolicy</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.ConcurrencyPolicy">
ConcurrencyPolicy
</a>
</em>
</td>
<td>
<p>ConcurrencyPolicy is the policy governing concurrent SparkApplication runs.</p>
</td>
</tr>
<tr>
<td>
<code>successfulRunHistoryLimit</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>SuccessfulRunHistoryLimit is the number of past successful runs of the application to keep.
Defaults to 1.</p>
</td>
</tr>
<tr>
<td>
<code>failedRunHistoryLimit</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>FailedRunHistoryLimit is the number of past failed runs of the application to keep.
Defaults to 1.</p>
</td>
</tr>
</table>
</td>
</tr>
<tr>
<td>
<code>status</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.ScheduledSparkApplicationStatus">
ScheduledSparkApplicationStatus
</a>
</em>
</td>
<td>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.SparkApplication">SparkApplication
</h3>
<div>
<p>SparkApplication is the Schema for the sparkapplications API</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>apiVersion</code><br/>
string</td>
<td>
<code>
sparkoperator.k8s.io/v1beta2
</code>
</td>
</tr>
<tr>
<td>
<code>kind</code><br/>
string
</td>
<td><code>SparkApplication</code></td>
</tr>
<tr>
<td>
<code>metadata</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#objectmeta-v1-meta">
Kubernetes meta/v1.ObjectMeta
</a>
</em>
</td>
<td>
Refer to the Kubernetes API documentation for the fields of the
<code>metadata</code> field.
</td>
</tr>
<tr>
<td>
<code>spec</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationSpec">
SparkApplicationSpec
</a>
</em>
</td>
<td>
<br/>
<br/>
<table>
<tr>
<td>
<code>managedBy</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ManagedBy indicates the controller managing this SparkApplication.
Set to &ldquo;sparkoperator.k8s.io/spark-operator&rdquo; for the built-in operator
(default behavior when field is omitted) or &ldquo;kueue.x-k8s.io/multikueue&rdquo;
to delegate reconciliation to MultiKueue. The field is immutable once set.</p>
</td>
</tr>
<tr>
<td>
<code>suspend</code><br/>
<em>
bool
</em>
</td>
<td>
<p>Suspend indicates whether the SparkApplication should be suspended.
When true, the controller skips submitting the Spark job.
If a SparkApplication is suspended after creation
(i.e. the flag goes from false to true), the Spark operator will delete
all active Pods associated with this SparkApplication.
Users must design their Spark application to gracefully handle this.</p>
</td>
</tr>
<tr>
<td>
<code>type</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationType">
SparkApplicationType
</a>
</em>
</td>
<td>
<p>Type tells the type of the Spark application.</p>
</td>
</tr>
<tr>
<td>
<code>sparkVersion</code><br/>
<em>
string
</em>
</td>
<td>
<p>SparkVersion is the version of Spark the application uses.</p>
</td>
</tr>
<tr>
<td>
<code>mode</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.DeployMode">
DeployMode
</a>
</em>
</td>
<td>
<p>Mode is the deployment mode of the Spark application.
Only cluster mode is supported. Client mode has been removed, see <a href="https://github.com/kubeflow/spark-operator/issues/3253">https://github.com/kubeflow/spark-operator/issues/3253</a>.</p>
</td>
</tr>
<tr>
<td>
<code>proxyUser</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ProxyUser specifies the user to impersonate when submitting the application.
It maps to the command-line flag &ldquo;&ndash;proxy-user&rdquo; in spark-submit.</p>
</td>
</tr>
<tr>
<td>
<code>image</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Image is the container image for the driver, executor, and init-container. Any custom container images for the
driver, executor, or init-container takes precedence over this.</p>
</td>
</tr>
<tr>
<td>
<code>imagePullPolicy</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ImagePullPolicy is the image pull policy for the driver, executor, and init-container.</p>
</td>
</tr>
<tr>
<td>
<code>imagePullSecrets</code><br/>
<em>
[]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ImagePullSecrets is the list of image-pull secrets.</p>
</td>
</tr>
<tr>
<td>
<code>mainClass</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>MainClass is the fully-qualified main class of the Spark application.
This only applies to Java/Scala Spark applications.</p>
</td>
</tr>
<tr>
<td>
<code>mainApplicationFile</code><br/>
<em>
string
</em>
</td>
<td>
<p>MainFile is the path to a bundled JAR, Python, or R file of the application.</p>
</td>
</tr>
<tr>
<td>
<code>arguments</code><br/>
<em>
[]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Arguments is a list of arguments to be passed to the application.</p>
</td>
</tr>
<tr>
<td>
<code>sparkConf</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>SparkConf carries user-specified Spark configuration properties as they would use the  &ldquo;&ndash;conf&rdquo; option in
spark-submit.</p>
</td>
</tr>
<tr>
<td>
<code>hadoopConf</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>HadoopConf carries user-specified Hadoop configuration properties as they would use the &ldquo;&ndash;conf&rdquo; option
in spark-submit. The SparkApplication controller automatically adds prefix &ldquo;spark.hadoop.&rdquo; to Hadoop
configuration properties.</p>
</td>
</tr>
<tr>
<td>
<code>sparkConfigMap</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>SparkConfigMap carries the name of the ConfigMap containing Spark configuration files such as log4j.properties.
The controller will add environment variable SPARK_CONF_DIR to the path where the ConfigMap is mounted to.</p>
</td>
</tr>
<tr>
<td>
<code>hadoopConfigMap</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>HadoopConfigMap carries the name of the ConfigMap containing Hadoop configuration files such as core-site.xml.
The controller will add environment variable HADOOP_CONF_DIR to the path where the ConfigMap is mounted to.</p>
</td>
</tr>
<tr>
<td>
<code>volumes</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#volume-v1-core">
[]Kubernetes core/v1.Volume
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Volumes is the list of Kubernetes volumes that can be mounted by the driver and/or executors.</p>
</td>
</tr>
<tr>
<td>
<code>driver</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.DriverSpec">
DriverSpec
</a>
</em>
</td>
<td>
<p>Driver is the driver specification.</p>
</td>
</tr>
<tr>
<td>
<code>executor</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.ExecutorSpec">
ExecutorSpec
</a>
</em>
</td>
<td>
<p>Executor is the executor specification.</p>
</td>
</tr>
<tr>
<td>
<code>deps</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.Dependencies">
Dependencies
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Deps captures all possible types of dependencies of a Spark application.</p>
</td>
</tr>
<tr>
<td>
<code>restartPolicy</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.RestartPolicy">
RestartPolicy
</a>
</em>
</td>
<td>
<p>RestartPolicy defines the policy on if and in which conditions the controller should restart an application.</p>
</td>
</tr>
<tr>
<td>
<code>nodeSelector</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>NodeSelector is the Kubernetes node selector to be added to the driver and executor pods.
This field is mutually exclusive with nodeSelector at podSpec level (driver or executor).
This field will be deprecated in future versions (at SparkApplicationSpec level).</p>
</td>
</tr>
<tr>
<td>
<code>failureRetries</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>FailureRetries is the number of times to retry a failed application before giving up.
This is best effort and actual retry attempts can be &gt;= the value specified.</p>
</td>
</tr>
<tr>
<td>
<code>retryInterval</code><br/>
<em>
int64
</em>
</td>
<td>
<em>(Optional)</em>
<p>RetryInterval is the unit of intervals in seconds between submission retries.</p>
</td>
</tr>
<tr>
<td>
<code>pythonVersion</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>This sets the major Python version of the docker
image used to run the driver and executor containers. Can either be 2 or 3, default 2.</p>
</td>
</tr>
<tr>
<td>
<code>memoryOverheadFactor</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>This sets the Memory Overhead Factor that will allocate memory to non-JVM memory.
For JVM-based jobs this value will default to 0.10, for non-JVM jobs 0.40. Value of this field will
be overridden by <code>Spec.Driver.MemoryOverhead</code> and <code>Spec.Executor.MemoryOverhead</code> if they are set.</p>
</td>
</tr>
<tr>
<td>
<code>monitoring</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.MonitoringSpec">
MonitoringSpec
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Monitoring configures how monitoring is handled.</p>
</td>
</tr>
<tr>
<td>
<code>batchScheduler</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>BatchScheduler configures which batch scheduler will be used for scheduling</p>
</td>
</tr>
<tr>
<td>
<code>timeToLiveSeconds</code><br/>
<em>
int64
</em>
</td>
<td>
<em>(Optional)</em>
<p>TimeToLiveSeconds defines the Time-To-Live (TTL) duration in seconds for this SparkApplication
after its termination.
The SparkApplication object will be garbage collected if the current time is more than the
TimeToLiveSeconds since its termination.</p>
</td>
</tr>
<tr>
<td>
<code>batchSchedulerOptions</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.BatchSchedulerConfiguration">
BatchSchedulerConfiguration
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>BatchSchedulerOptions provides fine-grained control on how to batch scheduling.</p>
</td>
</tr>
<tr>
<td>
<code>sparkUIOptions</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.SparkUIConfiguration">
SparkUIConfiguration
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>SparkUIOptions allows configuring the Service and the Ingress to expose the sparkUI</p>
</td>
</tr>
<tr>
<td>
<code>driverIngressOptions</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.DriverIngressConfiguration">
[]DriverIngressConfiguration
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>DriverIngressOptions allows configuring the Service and the Ingress to expose ports inside Spark Driver</p>
</td>
</tr>
<tr>
<td>
<code>dynamicAllocation</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.DynamicAllocation">
DynamicAllocation
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>DynamicAllocation configures dynamic allocation that becomes available for the Kubernetes
scheduler backend since Spark 3.0.</p>
</td>
</tr>
<tr>
<td>
<code>driverPodDisruptionBudget</code><br/>
<em>
bool
</em>
</td>
<td>
<em>(Optional)</em>
<p>DriverPodDisruptionBudget controls whether a PodDisruptionBudget is
created for the driver pod to prevent voluntary eviction (e.g.
kubectl drain) while the application is running. A PDB is only
created when this field is true AND the operator was started with
&ndash;enable-driver-pdb. When unset or false, no PDB is created. The
field has no effect when the operator-level gate is off.</p>
</td>
</tr>
</table>
</td>
</tr>
<tr>
<td>
<code>status</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationStatus">
SparkApplicationStatus
</a>
</em>
</td>
<td>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.ApplicationState">ApplicationState
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationStatus">SparkApplicationStatus</a>)
</p>
<div>
<p>ApplicationState tells the current state of the application and an error message in case of failures.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>state</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.ApplicationStateType">
ApplicationStateType
</a>
</em>
</td>
<td>
</td>
</tr>
<tr>
<td>
<code>errorMessage</code><br/>
<em>
string
</em>
</td>
<td>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.ApplicationStateType">ApplicationStateType
(<code>string</code> alias)</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.ApplicationState">ApplicationState</a>)
</p>
<div>
<p>ApplicationStateType represents the type of the current state of an application.</p>
</div>
<table>
<thead>
<tr>
<th>Value</th>
<th>Description</th>
</tr>
</thead>
<tbody><tr><td><p>&#34;COMPLETED&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;FAILED&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;SUBMISSION_FAILED&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;FAILING&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;INVALIDATING&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;PENDING_RERUN&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;RESUMING&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;RUNNING&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;SUBMITTED&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;SUCCEEDING&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;SUSPENDED&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;SUSPENDING&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;UNKNOWN&#34;</p></td>
<td></td>
</tr></tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.BatchSchedulerConfiguration">BatchSchedulerConfiguration
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationSpec">SparkApplicationSpec</a>)
</p>
<div>
<p>BatchSchedulerConfiguration used to configure how to batch scheduling Spark Application</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>queue</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Queue stands for the resource queue which the application belongs to, it&rsquo;s being used in Volcano batch scheduler.</p>
</td>
</tr>
<tr>
<td>
<code>priorityClassName</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>PriorityClassName stands for the name of k8s PriorityClass resource, it&rsquo;s being used in Volcano batch scheduler.</p>
</td>
</tr>
<tr>
<td>
<code>resources</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#resourcelist-v1-core">
Kubernetes core/v1.ResourceList
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Resources stands for the resource list custom request for. Usually it is used to define the lower-bound limit.
If specified, volcano scheduler will consider it as the resources requested.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.ConcurrencyPolicy">ConcurrencyPolicy
(<code>string</code> alias)</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.ScheduledSparkApplicationSpec">ScheduledSparkApplicationSpec</a>)
</p>
<div>
</div>
<table>
<thead>
<tr>
<th>Value</th>
<th>Description</th>
</tr>
</thead>
<tbody><tr><td><p>&#34;Allow&#34;</p></td>
<td><p>ConcurrencyAllow allows SparkApplications to run concurrently.</p>
</td>
</tr><tr><td><p>&#34;Forbid&#34;</p></td>
<td><p>ConcurrencyForbid forbids concurrent runs of SparkApplications, skipping the next run if the previous
one hasn&rsquo;t finished yet.</p>
</td>
</tr><tr><td><p>&#34;Replace&#34;</p></td>
<td><p>ConcurrencyReplace kills the currently running SparkApplication instance and replaces it with a new one.</p>
</td>
</tr></tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.Dependencies">Dependencies
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationSpec">SparkApplicationSpec</a>)
</p>
<div>
<p>Dependencies specifies all possible types of dependencies of a Spark application.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>jars</code><br/>
<em>
[]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Jars is a list of JAR files the Spark application depends on.</p>
</td>
</tr>
<tr>
<td>
<code>files</code><br/>
<em>
[]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Files is a list of files the Spark application depends on.</p>
</td>
</tr>
<tr>
<td>
<code>pyFiles</code><br/>
<em>
[]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>PyFiles is a list of Python files the Spark application depends on.</p>
</td>
</tr>
<tr>
<td>
<code>packages</code><br/>
<em>
[]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Packages is a list of maven coordinates of jars to include on the driver and executor
classpaths. This will search the local maven repo, then maven central and any additional
remote repositories given by the &ldquo;repositories&rdquo; option.
Each package should be of the form &ldquo;groupId:artifactId:version&rdquo;.</p>
</td>
</tr>
<tr>
<td>
<code>excludePackages</code><br/>
<em>
[]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ExcludePackages is a list of &ldquo;groupId:artifactId&rdquo;, to exclude while resolving the
dependencies provided in Packages to avoid dependency conflicts.</p>
</td>
</tr>
<tr>
<td>
<code>repositories</code><br/>
<em>
[]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Repositories is a list of additional remote repositories to search for the maven coordinate
given with the &ldquo;packages&rdquo; option.</p>
</td>
</tr>
<tr>
<td>
<code>archives</code><br/>
<em>
[]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Archives is a list of archives to be extracted into the working directory of each executor.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.DeployMode">DeployMode
(<code>string</code> alias)</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationSpec">SparkApplicationSpec</a>)
</p>
<div>
<p>DeployMode describes the type of deployment of a Spark application.</p>
</div>
<table>
<thead>
<tr>
<th>Value</th>
<th>Description</th>
</tr>
</thead>
<tbody><tr><td><p>&#34;client&#34;</p></td>
<td><p>Deprecated: client mode will be removed in the next API version, see <a href="https://github.com/kubeflow/spark-operator/issues/3253">https://github.com/kubeflow/spark-operator/issues/3253</a>.</p>
</td>
</tr><tr><td><p>&#34;cluster&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;in-cluster-client&#34;</p></td>
<td><p>Deprecated: in-cluster-client mode will be removed in the next API version, see <a href="https://github.com/kubeflow/spark-operator/issues/3253">https://github.com/kubeflow/spark-operator/issues/3253</a>.</p>
</td>
</tr></tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.DriverInfo">DriverInfo
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationStatus">SparkApplicationStatus</a>)
</p>
<div>
<p>DriverInfo captures information about the driver.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>webUIServiceName</code><br/>
<em>
string
</em>
</td>
<td>
</td>
</tr>
<tr>
<td>
<code>webUIAddress</code><br/>
<em>
string
</em>
</td>
<td>
<p>UI Details for the UI created via ClusterIP service accessible from within the cluster.</p>
</td>
</tr>
<tr>
<td>
<code>webUIPort</code><br/>
<em>
int32
</em>
</td>
<td>
</td>
</tr>
<tr>
<td>
<code>webUIIngressName</code><br/>
<em>
string
</em>
</td>
<td>
<p>Ingress Details if an ingress for the UI was created.</p>
</td>
</tr>
<tr>
<td>
<code>webUIIngressAddress</code><br/>
<em>
string
</em>
</td>
<td>
</td>
</tr>
<tr>
<td>
<code>podName</code><br/>
<em>
string
</em>
</td>
<td>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.DriverIngressConfiguration">DriverIngressConfiguration
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationSpec">SparkApplicationSpec</a>)
</p>
<div>
<p>DriverIngressConfiguration is for driver ingress specific configuration parameters.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>servicePort</code><br/>
<em>
int32
</em>
</td>
<td>
<p>ServicePort allows configuring the port at service level that might be different from the targetPort.</p>
</td>
</tr>
<tr>
<td>
<code>servicePortName</code><br/>
<em>
string
</em>
</td>
<td>
<p>ServicePortName allows configuring the name of the service port.
This may be useful for sidecar proxies like Envoy injected by Istio which require specific ports names to treat traffic as proper HTTP.</p>
</td>
</tr>
<tr>
<td>
<code>serviceType</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#servicetype-v1-core">
Kubernetes core/v1.ServiceType
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>ServiceType allows configuring the type of the service. Defaults to ClusterIP.</p>
</td>
</tr>
<tr>
<td>
<code>serviceAnnotations</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ServiceAnnotations is a map of key,value pairs of annotations that might be added to the service object.</p>
</td>
</tr>
<tr>
<td>
<code>serviceLabels</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ServiceLabels is a map of key,value pairs of labels that might be added to the service object.</p>
</td>
</tr>
<tr>
<td>
<code>ingressURLFormat</code><br/>
<em>
string
</em>
</td>
<td>
<p>IngressURLFormat is the URL for the ingress.</p>
</td>
</tr>
<tr>
<td>
<code>ingressAnnotations</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>IngressAnnotations is a map of key,value pairs of annotations that might be added to the ingress object. i.e. specify nginx as ingress.class</p>
</td>
</tr>
<tr>
<td>
<code>ingressTLS</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#ingresstls-v1-networking">
[]Kubernetes networking/v1.IngressTLS
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>TlsHosts is useful If we need to declare SSL certificates to the ingress object</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.DriverSpec">DriverSpec
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationSpec">SparkApplicationSpec</a>)
</p>
<div>
<p>DriverSpec is specification of the driver.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>SparkPodSpec</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.SparkPodSpec">
SparkPodSpec
</a>
</em>
</td>
<td>
<p>
(Members of <code>SparkPodSpec</code> are embedded into this type.)
</p>
</td>
</tr>
<tr>
<td>
<code>podName</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>PodName is the name of the driver pod that the user creates. This is used for the
in-cluster client mode in which the user creates a client pod where the driver of
the user application runs. It&rsquo;s an error to set this field if Mode is not
in-cluster-client.</p>
</td>
</tr>
<tr>
<td>
<code>coreRequest</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>CoreRequest is the physical CPU core request for the driver.
Maps to <code>spark.kubernetes.driver.request.cores</code> that is available since Spark 3.0.</p>
</td>
</tr>
<tr>
<td>
<code>javaOptions</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>JavaOptions is a string of extra JVM options to pass to the driver. For instance,
GC settings or other logging.</p>
</td>
</tr>
<tr>
<td>
<code>lifecycle</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#lifecycle-v1-core">
Kubernetes core/v1.Lifecycle
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Lifecycle for running preStop or postStart commands</p>
</td>
</tr>
<tr>
<td>
<code>kubernetesMaster</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>KubernetesMaster is the URL of the Kubernetes master used by the driver to manage executor pods and
other Kubernetes resources. Default to <a href="https://kubernetes.default.svc">https://kubernetes.default.svc</a>.</p>
</td>
</tr>
<tr>
<td>
<code>serviceAnnotations</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ServiceAnnotations defines the annotations to be added to the Kubernetes headless service used by
executors to connect to the driver.</p>
</td>
</tr>
<tr>
<td>
<code>serviceLabels</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ServiceLabels defines the labels to be added to the Kubernetes headless service used by
executors to connect to the driver.</p>
</td>
</tr>
<tr>
<td>
<code>ports</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.Port">
[]Port
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Ports settings for the pods, following the Kubernetes specifications.</p>
</td>
</tr>
<tr>
<td>
<code>priorityClassName</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>PriorityClassName is the name of the PriorityClass for the driver pod.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.DriverState">DriverState
(<code>string</code> alias)</h3>
<div>
<p>DriverState tells the current state of a spark driver.</p>
</div>
<table>
<thead>
<tr>
<th>Value</th>
<th>Description</th>
</tr>
</thead>
<tbody><tr><td><p>&#34;COMPLETED&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;FAILED&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;PENDING&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;RUNNING&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;UNKNOWN&#34;</p></td>
<td></td>
</tr></tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.DynamicAllocation">DynamicAllocation
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationSpec">SparkApplicationSpec</a>)
</p>
<div>
<p>DynamicAllocation contains configuration options for dynamic allocation.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>enabled</code><br/>
<em>
bool
</em>
</td>
<td>
<p>Enabled controls whether dynamic allocation is enabled or not.</p>
</td>
</tr>
<tr>
<td>
<code>initialExecutors</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>InitialExecutors is the initial number of executors to request. If .spec.executor.instances
is also set, the initial number of executors is set to the bigger of that and this option.</p>
</td>
</tr>
<tr>
<td>
<code>minExecutors</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>MinExecutors is the lower bound for the number of executors if dynamic allocation is enabled.</p>
</td>
</tr>
<tr>
<td>
<code>maxExecutors</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>MaxExecutors is the upper bound for the number of executors if dynamic allocation is enabled.</p>
</td>
</tr>
<tr>
<td>
<code>shuffleTrackingEnabled</code><br/>
<em>
bool
</em>
</td>
<td>
<em>(Optional)</em>
<p>ShuffleTrackingEnabled enables shuffle file tracking for executors, which allows dynamic allocation without
the need for an external shuffle service. This option will try to keep alive executors that are storing
shuffle data for active jobs. If external shuffle service is enabled, set ShuffleTrackingEnabled to false.
ShuffleTrackingEnabled is true by default if dynamicAllocation.enabled is true.</p>
</td>
</tr>
<tr>
<td>
<code>shuffleTrackingTimeout</code><br/>
<em>
int64
</em>
</td>
<td>
<em>(Optional)</em>
<p>ShuffleTrackingTimeout controls the timeout in milliseconds for executors that are holding
shuffle data if shuffle tracking is enabled (true by default if dynamic allocation is enabled).</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.ExecutorSpec">ExecutorSpec
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationSpec">SparkApplicationSpec</a>)
</p>
<div>
<p>ExecutorSpec is specification of the executor.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>SparkPodSpec</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.SparkPodSpec">
SparkPodSpec
</a>
</em>
</td>
<td>
<p>
(Members of <code>SparkPodSpec</code> are embedded into this type.)
</p>
</td>
</tr>
<tr>
<td>
<code>instances</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>Instances is the number of executor instances.</p>
</td>
</tr>
<tr>
<td>
<code>coreRequest</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>CoreRequest is the physical CPU core request for the executors.
Maps to <code>spark.kubernetes.executor.request.cores</code> that is available since Spark 2.4.</p>
</td>
</tr>
<tr>
<td>
<code>javaOptions</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>JavaOptions is a string of extra JVM options to pass to the executors. For instance,
GC settings or other logging.</p>
</td>
</tr>
<tr>
<td>
<code>lifecycle</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#lifecycle-v1-core">
Kubernetes core/v1.Lifecycle
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Lifecycle for running preStop or postStart commands</p>
</td>
</tr>
<tr>
<td>
<code>deleteOnTermination</code><br/>
<em>
bool
</em>
</td>
<td>
<em>(Optional)</em>
<p>DeleteOnTermination specify whether executor pods should be deleted in case of failure or normal termination.
Maps to <code>spark.kubernetes.executor.deleteOnTermination</code> that is available since Spark 3.0.</p>
</td>
</tr>
<tr>
<td>
<code>ports</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.Port">
[]Port
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Ports settings for the pods, following the Kubernetes specifications.</p>
</td>
</tr>
<tr>
<td>
<code>priorityClassName</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>PriorityClassName is the name of the PriorityClass for the executor pod.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.ExecutorState">ExecutorState
(<code>string</code> alias)</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationStatus">SparkApplicationStatus</a>)
</p>
<div>
<p>ExecutorState tells the current state of an executor.</p>
</div>
<table>
<thead>
<tr>
<th>Value</th>
<th>Description</th>
</tr>
</thead>
<tbody><tr><td><p>&#34;COMPLETED&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;FAILED&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;PENDING&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;RUNNING&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;UNKNOWN&#34;</p></td>
<td></td>
</tr></tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.ExecutorStatus">ExecutorStatus
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationStatus">SparkApplicationStatus</a>)
</p>
<div>
<p>ExecutorStatus counts the executor pods of a submission. The counts are taken from the pods, so
they do not depend on ExecutorState, which stops recording executors beyond
MaxTrackedExecutorPerApp. A count that is unset is 0.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>submissionID</code><br/>
<em>
string
</em>
</td>
<td>
<p>SubmissionID is the submission the counts belong to. Counts of another submission than the
application&rsquo;s are stale, and the operator starts them over.</p>
</td>
</tr>
<tr>
<td>
<code>active</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>Active is the number of executor pods which are pending, including those held by a
scheduling gate, or running, and are not terminating.</p>
</td>
</tr>
<tr>
<td>
<code>terminating</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>Terminating is the number of executor pods which are pending or running and are being
deleted.</p>
</td>
</tr>
<tr>
<td>
<code>ready</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>Ready is the number of executor pods which are running and ready, and are not terminating.</p>
</td>
</tr>
<tr>
<td>
<code>maxExecutorID</code><br/>
<em>
int64
</em>
</td>
<td>
<em>(Optional)</em>
<p>MaxExecutorID is the highest executor ID of the submission so far. Spark never reuses
executor IDs, so it never decreases within a submission, and it changes with every scale-up.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.GPUSpec">GPUSpec
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkPodSpec">SparkPodSpec</a>)
</p>
<div>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>name</code><br/>
<em>
string
</em>
</td>
<td>
<p>Name is GPU resource name, such as: nvidia.com/gpu or amd.com/gpu</p>
</td>
</tr>
<tr>
<td>
<code>quantity</code><br/>
<em>
int64
</em>
</td>
<td>
<p>Quantity is the number of GPUs to request for driver or executor.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.MonitoringSpec">MonitoringSpec
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationSpec">SparkApplicationSpec</a>)
</p>
<div>
<p>MonitoringSpec defines the monitoring specification.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>exposeDriverMetrics</code><br/>
<em>
bool
</em>
</td>
<td>
<p>ExposeDriverMetrics specifies whether to expose metrics on the driver.</p>
</td>
</tr>
<tr>
<td>
<code>exposeExecutorMetrics</code><br/>
<em>
bool
</em>
</td>
<td>
<p>ExposeExecutorMetrics specifies whether to expose metrics on the executors.</p>
</td>
</tr>
<tr>
<td>
<code>metricsProperties</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>MetricsProperties is the content of a custom metrics.properties for configuring the Spark metric system.
If not specified, the content in spark-docker/conf/metrics.properties will be used.</p>
</td>
</tr>
<tr>
<td>
<code>metricsPropertiesFile</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>MetricsPropertiesFile is the container local path of file metrics.properties for configuring
the Spark metric system. If not specified, value /etc/metrics/conf/metrics.properties will be used.</p>
</td>
</tr>
<tr>
<td>
<code>prometheus</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.PrometheusSpec">
PrometheusSpec
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Prometheus is for configuring the Prometheus JMX exporter.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.NameKey">NameKey
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkPodSpec">SparkPodSpec</a>)
</p>
<div>
<p>NameKey represents the name and key of a SecretKeyRef.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>name</code><br/>
<em>
string
</em>
</td>
<td>
</td>
</tr>
<tr>
<td>
<code>key</code><br/>
<em>
string
</em>
</td>
<td>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.NamePath">NamePath
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkPodSpec">SparkPodSpec</a>)
</p>
<div>
<p>NamePath is a pair of a name and a path to which the named objects should be mounted to.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>name</code><br/>
<em>
string
</em>
</td>
<td>
</td>
</tr>
<tr>
<td>
<code>path</code><br/>
<em>
string
</em>
</td>
<td>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.Port">Port
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.DriverSpec">DriverSpec</a>, <a href="#sparkoperator.k8s.io/v1beta2.ExecutorSpec">ExecutorSpec</a>)
</p>
<div>
<p>Port represents the port definition in the pods objects.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>name</code><br/>
<em>
string
</em>
</td>
<td>
</td>
</tr>
<tr>
<td>
<code>protocol</code><br/>
<em>
string
</em>
</td>
<td>
</td>
</tr>
<tr>
<td>
<code>containerPort</code><br/>
<em>
int32
</em>
</td>
<td>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.PrometheusSpec">PrometheusSpec
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.MonitoringSpec">MonitoringSpec</a>)
</p>
<div>
<p>PrometheusSpec defines the Prometheus specification when Prometheus is to be used for
collecting and exposing metrics.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>jmxExporterJar</code><br/>
<em>
string
</em>
</td>
<td>
<p>JmxExporterJar is the path to the Prometheus JMX exporter jar in the container.</p>
</td>
</tr>
<tr>
<td>
<code>port</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>Port is the port of the HTTP server run by the Prometheus JMX exporter.
If not specified, 8090 will be used as the default.</p>
</td>
</tr>
<tr>
<td>
<code>portName</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>PortName is the port name of prometheus JMX exporter port.
If not specified, jmx-exporter will be used as the default.</p>
</td>
</tr>
<tr>
<td>
<code>configFile</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ConfigFile is the path to the custom Prometheus configuration file provided in the Spark image.
ConfigFile takes precedence over Configuration, which is shown below.</p>
</td>
</tr>
<tr>
<td>
<code>configuration</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Configuration is the content of the Prometheus configuration needed by the Prometheus JMX exporter.
If not specified, the content in spark-docker/conf/prometheus.yaml will be used.
Configuration has no effect if ConfigFile is set.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.RestartPolicy">RestartPolicy
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationSpec">SparkApplicationSpec</a>)
</p>
<div>
<p>RestartPolicy is the policy of if and in which conditions the controller should restart a terminated application.
This completely defines actions to be taken on any kind of Failures during an application run.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>type</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.RestartPolicyType">
RestartPolicyType
</a>
</em>
</td>
<td>
<p>Type specifies the RestartPolicyType.</p>
</td>
</tr>
<tr>
<td>
<code>onSubmissionFailureRetries</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>OnSubmissionFailureRetries is the number of times to retry submitting an application before giving up.
This is best effort and actual retry attempts can be &gt;= the value specified due to caching.
These are required if RestartPolicy is OnFailure.</p>
</td>
</tr>
<tr>
<td>
<code>onFailureRetries</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>OnFailureRetries the number of times to retry running an application before giving up.</p>
</td>
</tr>
<tr>
<td>
<code>onSubmissionFailureRetryInterval</code><br/>
<em>
int64
</em>
</td>
<td>
<em>(Optional)</em>
<p>OnSubmissionFailureRetryInterval is the interval in seconds between retries on failed submissions.</p>
</td>
</tr>
<tr>
<td>
<code>onFailureRetryInterval</code><br/>
<em>
int64
</em>
</td>
<td>
<em>(Optional)</em>
<p>OnFailureRetryInterval is the interval in seconds between retries on failed runs.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.RestartPolicyType">RestartPolicyType
(<code>string</code> alias)</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.RestartPolicy">RestartPolicy</a>)
</p>
<div>
</div>
<table>
<thead>
<tr>
<th>Value</th>
<th>Description</th>
</tr>
</thead>
<tbody><tr><td><p>&#34;Always&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;Never&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;OnFailure&#34;</p></td>
<td></td>
</tr></tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.ScheduleState">ScheduleState
(<code>string</code> alias)</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.ScheduledSparkApplicationStatus">ScheduledSparkApplicationStatus</a>)
</p>
<div>
</div>
<table>
<thead>
<tr>
<th>Value</th>
<th>Description</th>
</tr>
</thead>
<tbody><tr><td><p>&#34;FailedValidation&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;Scheduled&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;Validating&#34;</p></td>
<td></td>
</tr></tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.ScheduledSparkApplicationSpec">ScheduledSparkApplicationSpec
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.ScheduledSparkApplication">ScheduledSparkApplication</a>)
</p>
<div>
<p>ScheduledSparkApplicationSpec defines the desired state of ScheduledSparkApplication.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>schedule</code><br/>
<em>
string
</em>
</td>
<td>
<p>Schedule is a cron schedule on which the application should run.</p>
</td>
</tr>
<tr>
<td>
<code>timeZone</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>TimeZone is the time zone in which the cron schedule will be interpreted in.
This value is passed to time.LoadLocation, so it must be either &ldquo;Local&rdquo;, &ldquo;UTC&rdquo;,
or a valid IANA location name e.g. &ldquo;America/New_York&rdquo;.
Defaults to &ldquo;Local&rdquo;.</p>
</td>
</tr>
<tr>
<td>
<code>template</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationSpec">
SparkApplicationSpec
</a>
</em>
</td>
<td>
<p>Template is a template from which SparkApplication instances can be created.</p>
</td>
</tr>
<tr>
<td>
<code>suspend</code><br/>
<em>
bool
</em>
</td>
<td>
<em>(Optional)</em>
<p>Suspend is a flag telling the controller to suspend subsequent runs of the application if set to true.
Defaults to false.</p>
</td>
</tr>
<tr>
<td>
<code>concurrencyPolicy</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.ConcurrencyPolicy">
ConcurrencyPolicy
</a>
</em>
</td>
<td>
<p>ConcurrencyPolicy is the policy governing concurrent SparkApplication runs.</p>
</td>
</tr>
<tr>
<td>
<code>successfulRunHistoryLimit</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>SuccessfulRunHistoryLimit is the number of past successful runs of the application to keep.
Defaults to 1.</p>
</td>
</tr>
<tr>
<td>
<code>failedRunHistoryLimit</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>FailedRunHistoryLimit is the number of past failed runs of the application to keep.
Defaults to 1.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.ScheduledSparkApplicationStatus">ScheduledSparkApplicationStatus
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.ScheduledSparkApplication">ScheduledSparkApplication</a>)
</p>
<div>
<p>ScheduledSparkApplicationStatus defines the observed state of ScheduledSparkApplication.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>lastRun</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#time-v1-meta">
Kubernetes meta/v1.Time
</a>
</em>
</td>
<td>
<p>LastRun is the time when the last run of the application started.</p>
</td>
</tr>
<tr>
<td>
<code>nextRun</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#time-v1-meta">
Kubernetes meta/v1.Time
</a>
</em>
</td>
<td>
<p>NextRun is the time when the next run of the application will start.</p>
</td>
</tr>
<tr>
<td>
<code>lastRunName</code><br/>
<em>
string
</em>
</td>
<td>
<p>LastRunName is the name of the SparkApplication for the most recent run of the application.</p>
</td>
</tr>
<tr>
<td>
<code>pastSuccessfulRunNames</code><br/>
<em>
[]string
</em>
</td>
<td>
<p>PastSuccessfulRunNames keeps the names of SparkApplications for past successful runs.</p>
</td>
</tr>
<tr>
<td>
<code>pastFailedRunNames</code><br/>
<em>
[]string
</em>
</td>
<td>
<p>PastFailedRunNames keeps the names of SparkApplications for past failed runs.</p>
</td>
</tr>
<tr>
<td>
<code>scheduleState</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.ScheduleState">
ScheduleState
</a>
</em>
</td>
<td>
<p>ScheduleState is the current scheduling state of the application.</p>
</td>
</tr>
<tr>
<td>
<code>reason</code><br/>
<em>
string
</em>
</td>
<td>
<p>Reason tells why the ScheduledSparkApplication is in the particular ScheduleState.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.SecretInfo">SecretInfo
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkPodSpec">SparkPodSpec</a>)
</p>
<div>
<p>SecretInfo captures information of a secret.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>name</code><br/>
<em>
string
</em>
</td>
<td>
</td>
</tr>
<tr>
<td>
<code>path</code><br/>
<em>
string
</em>
</td>
<td>
</td>
</tr>
<tr>
<td>
<code>secretType</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.SecretType">
SecretType
</a>
</em>
</td>
<td>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.SecretType">SecretType
(<code>string</code> alias)</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SecretInfo">SecretInfo</a>)
</p>
<div>
<p>SecretType tells the type of a secret.</p>
</div>
<table>
<thead>
<tr>
<th>Value</th>
<th>Description</th>
</tr>
</thead>
<tbody><tr><td><p>&#34;GCPServiceAccount&#34;</p></td>
<td><p>SecretTypeGCPServiceAccount is for secrets from a GCP service account Json key file that needs
the environment variable GOOGLE_APPLICATION_CREDENTIALS.</p>
</td>
</tr><tr><td><p>&#34;Generic&#34;</p></td>
<td><p>SecretTypeGeneric is for secrets that needs no special handling.</p>
</td>
</tr><tr><td><p>&#34;HadoopDelegationToken&#34;</p></td>
<td><p>SecretTypeHadoopDelegationToken is for secrets from an Hadoop delegation token that needs the
environment variable HADOOP_TOKEN_FILE_LOCATION.</p>
</td>
</tr></tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.SparkApplicationSpec">SparkApplicationSpec
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplication">SparkApplication</a>, <a href="#sparkoperator.k8s.io/v1beta2.ScheduledSparkApplicationSpec">ScheduledSparkApplicationSpec</a>)
</p>
<div>
<p>SparkApplicationSpec defines the desired state of SparkApplication
It carries every pieces of information a spark-submit command takes and recognizes.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>managedBy</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ManagedBy indicates the controller managing this SparkApplication.
Set to &ldquo;sparkoperator.k8s.io/spark-operator&rdquo; for the built-in operator
(default behavior when field is omitted) or &ldquo;kueue.x-k8s.io/multikueue&rdquo;
to delegate reconciliation to MultiKueue. The field is immutable once set.</p>
</td>
</tr>
<tr>
<td>
<code>suspend</code><br/>
<em>
bool
</em>
</td>
<td>
<p>Suspend indicates whether the SparkApplication should be suspended.
When true, the controller skips submitting the Spark job.
If a SparkApplication is suspended after creation
(i.e. the flag goes from false to true), the Spark operator will delete
all active Pods associated with this SparkApplication.
Users must design their Spark application to gracefully handle this.</p>
</td>
</tr>
<tr>
<td>
<code>type</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationType">
SparkApplicationType
</a>
</em>
</td>
<td>
<p>Type tells the type of the Spark application.</p>
</td>
</tr>
<tr>
<td>
<code>sparkVersion</code><br/>
<em>
string
</em>
</td>
<td>
<p>SparkVersion is the version of Spark the application uses.</p>
</td>
</tr>
<tr>
<td>
<code>mode</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.DeployMode">
DeployMode
</a>
</em>
</td>
<td>
<p>Mode is the deployment mode of the Spark application.
Only cluster mode is supported. Client mode has been removed, see <a href="https://github.com/kubeflow/spark-operator/issues/3253">https://github.com/kubeflow/spark-operator/issues/3253</a>.</p>
</td>
</tr>
<tr>
<td>
<code>proxyUser</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ProxyUser specifies the user to impersonate when submitting the application.
It maps to the command-line flag &ldquo;&ndash;proxy-user&rdquo; in spark-submit.</p>
</td>
</tr>
<tr>
<td>
<code>image</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Image is the container image for the driver, executor, and init-container. Any custom container images for the
driver, executor, or init-container takes precedence over this.</p>
</td>
</tr>
<tr>
<td>
<code>imagePullPolicy</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ImagePullPolicy is the image pull policy for the driver, executor, and init-container.</p>
</td>
</tr>
<tr>
<td>
<code>imagePullSecrets</code><br/>
<em>
[]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ImagePullSecrets is the list of image-pull secrets.</p>
</td>
</tr>
<tr>
<td>
<code>mainClass</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>MainClass is the fully-qualified main class of the Spark application.
This only applies to Java/Scala Spark applications.</p>
</td>
</tr>
<tr>
<td>
<code>mainApplicationFile</code><br/>
<em>
string
</em>
</td>
<td>
<p>MainFile is the path to a bundled JAR, Python, or R file of the application.</p>
</td>
</tr>
<tr>
<td>
<code>arguments</code><br/>
<em>
[]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Arguments is a list of arguments to be passed to the application.</p>
</td>
</tr>
<tr>
<td>
<code>sparkConf</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>SparkConf carries user-specified Spark configuration properties as they would use the  &ldquo;&ndash;conf&rdquo; option in
spark-submit.</p>
</td>
</tr>
<tr>
<td>
<code>hadoopConf</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>HadoopConf carries user-specified Hadoop configuration properties as they would use the &ldquo;&ndash;conf&rdquo; option
in spark-submit. The SparkApplication controller automatically adds prefix &ldquo;spark.hadoop.&rdquo; to Hadoop
configuration properties.</p>
</td>
</tr>
<tr>
<td>
<code>sparkConfigMap</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>SparkConfigMap carries the name of the ConfigMap containing Spark configuration files such as log4j.properties.
The controller will add environment variable SPARK_CONF_DIR to the path where the ConfigMap is mounted to.</p>
</td>
</tr>
<tr>
<td>
<code>hadoopConfigMap</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>HadoopConfigMap carries the name of the ConfigMap containing Hadoop configuration files such as core-site.xml.
The controller will add environment variable HADOOP_CONF_DIR to the path where the ConfigMap is mounted to.</p>
</td>
</tr>
<tr>
<td>
<code>volumes</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#volume-v1-core">
[]Kubernetes core/v1.Volume
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Volumes is the list of Kubernetes volumes that can be mounted by the driver and/or executors.</p>
</td>
</tr>
<tr>
<td>
<code>driver</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.DriverSpec">
DriverSpec
</a>
</em>
</td>
<td>
<p>Driver is the driver specification.</p>
</td>
</tr>
<tr>
<td>
<code>executor</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.ExecutorSpec">
ExecutorSpec
</a>
</em>
</td>
<td>
<p>Executor is the executor specification.</p>
</td>
</tr>
<tr>
<td>
<code>deps</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.Dependencies">
Dependencies
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Deps captures all possible types of dependencies of a Spark application.</p>
</td>
</tr>
<tr>
<td>
<code>restartPolicy</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.RestartPolicy">
RestartPolicy
</a>
</em>
</td>
<td>
<p>RestartPolicy defines the policy on if and in which conditions the controller should restart an application.</p>
</td>
</tr>
<tr>
<td>
<code>nodeSelector</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>NodeSelector is the Kubernetes node selector to be added to the driver and executor pods.
This field is mutually exclusive with nodeSelector at podSpec level (driver or executor).
This field will be deprecated in future versions (at SparkApplicationSpec level).</p>
</td>
</tr>
<tr>
<td>
<code>failureRetries</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>FailureRetries is the number of times to retry a failed application before giving up.
This is best effort and actual retry attempts can be &gt;= the value specified.</p>
</td>
</tr>
<tr>
<td>
<code>retryInterval</code><br/>
<em>
int64
</em>
</td>
<td>
<em>(Optional)</em>
<p>RetryInterval is the unit of intervals in seconds between submission retries.</p>
</td>
</tr>
<tr>
<td>
<code>pythonVersion</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>This sets the major Python version of the docker
image used to run the driver and executor containers. Can either be 2 or 3, default 2.</p>
</td>
</tr>
<tr>
<td>
<code>memoryOverheadFactor</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>This sets the Memory Overhead Factor that will allocate memory to non-JVM memory.
For JVM-based jobs this value will default to 0.10, for non-JVM jobs 0.40. Value of this field will
be overridden by <code>Spec.Driver.MemoryOverhead</code> and <code>Spec.Executor.MemoryOverhead</code> if they are set.</p>
</td>
</tr>
<tr>
<td>
<code>monitoring</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.MonitoringSpec">
MonitoringSpec
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Monitoring configures how monitoring is handled.</p>
</td>
</tr>
<tr>
<td>
<code>batchScheduler</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>BatchScheduler configures which batch scheduler will be used for scheduling</p>
</td>
</tr>
<tr>
<td>
<code>timeToLiveSeconds</code><br/>
<em>
int64
</em>
</td>
<td>
<em>(Optional)</em>
<p>TimeToLiveSeconds defines the Time-To-Live (TTL) duration in seconds for this SparkApplication
after its termination.
The SparkApplication object will be garbage collected if the current time is more than the
TimeToLiveSeconds since its termination.</p>
</td>
</tr>
<tr>
<td>
<code>batchSchedulerOptions</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.BatchSchedulerConfiguration">
BatchSchedulerConfiguration
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>BatchSchedulerOptions provides fine-grained control on how to batch scheduling.</p>
</td>
</tr>
<tr>
<td>
<code>sparkUIOptions</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.SparkUIConfiguration">
SparkUIConfiguration
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>SparkUIOptions allows configuring the Service and the Ingress to expose the sparkUI</p>
</td>
</tr>
<tr>
<td>
<code>driverIngressOptions</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.DriverIngressConfiguration">
[]DriverIngressConfiguration
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>DriverIngressOptions allows configuring the Service and the Ingress to expose ports inside Spark Driver</p>
</td>
</tr>
<tr>
<td>
<code>dynamicAllocation</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.DynamicAllocation">
DynamicAllocation
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>DynamicAllocation configures dynamic allocation that becomes available for the Kubernetes
scheduler backend since Spark 3.0.</p>
</td>
</tr>
<tr>
<td>
<code>driverPodDisruptionBudget</code><br/>
<em>
bool
</em>
</td>
<td>
<em>(Optional)</em>
<p>DriverPodDisruptionBudget controls whether a PodDisruptionBudget is
created for the driver pod to prevent voluntary eviction (e.g.
kubectl drain) while the application is running. A PDB is only
created when this field is true AND the operator was started with
&ndash;enable-driver-pdb. When unset or false, no PDB is created. The
field has no effect when the operator-level gate is off.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.SparkApplicationStatus">SparkApplicationStatus
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplication">SparkApplication</a>)
</p>
<div>
<p>SparkApplicationStatus defines the observed state of SparkApplication</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>sparkApplicationId</code><br/>
<em>
string
</em>
</td>
<td>
<p>SparkApplicationID is set by the spark-distribution(via spark.app.id config) on the driver and executor pods</p>
</td>
</tr>
<tr>
<td>
<code>submissionID</code><br/>
<em>
string
</em>
</td>
<td>
<p>SubmissionID is a unique ID of the current submission of the application.</p>
</td>
</tr>
<tr>
<td>
<code>lastSubmissionAttemptTime</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#time-v1-meta">
Kubernetes meta/v1.Time
</a>
</em>
</td>
<td>
<p>LastSubmissionAttemptTime is the time for the last application submission attempt.</p>
</td>
</tr>
<tr>
<td>
<code>terminationTime</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#time-v1-meta">
Kubernetes meta/v1.Time
</a>
</em>
</td>
<td>
<p>CompletionTime is the time when the application runs to completion if it does.</p>
</td>
</tr>
<tr>
<td>
<code>driverInfo</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.DriverInfo">
DriverInfo
</a>
</em>
</td>
<td>
<p>DriverInfo has information about the driver.</p>
</td>
</tr>
<tr>
<td>
<code>applicationState</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.ApplicationState">
ApplicationState
</a>
</em>
</td>
<td>
<p>AppState tells the overall application state.</p>
</td>
</tr>
<tr>
<td>
<code>executorState</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.ExecutorState">
map[string]github.com/kubeflow/spark-operator/v2/api/v1beta2.ExecutorState
</a>
</em>
</td>
<td>
<p>ExecutorState records the state of executors by executor Pod names.</p>
</td>
</tr>
<tr>
<td>
<code>executors</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.ExecutorStatus">
ExecutorStatus
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Executors counts the executor pods of the current submission. It is unset until an executor
pod is observed.</p>
</td>
</tr>
<tr>
<td>
<code>executionAttempts</code><br/>
<em>
int32
</em>
</td>
<td>
<p>ExecutionAttempts is the total number of attempts to run a submitted application to completion.
Incremented upon each attempted run of the application and reset upon invalidation.</p>
</td>
</tr>
<tr>
<td>
<code>submissionAttempts</code><br/>
<em>
int32
</em>
</td>
<td>
<p>SubmissionAttempts is the total number of attempts to submit an application to run.
Incremented upon each attempted submission of the application and reset upon invalidation and rerun.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.SparkApplicationType">SparkApplicationType
(<code>string</code> alias)</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationSpec">SparkApplicationSpec</a>)
</p>
<div>
<p>SparkApplicationType describes the type of a Spark application.</p>
</div>
<table>
<thead>
<tr>
<th>Value</th>
<th>Description</th>
</tr>
</thead>
<tbody><tr><td><p>&#34;Java&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;Python&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;R&#34;</p></td>
<td></td>
</tr><tr><td><p>&#34;Scala&#34;</p></td>
<td></td>
</tr></tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.SparkPodSpec">SparkPodSpec
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.DriverSpec">DriverSpec</a>, <a href="#sparkoperator.k8s.io/v1beta2.ExecutorSpec">ExecutorSpec</a>)
</p>
<div>
<p>SparkPodSpec defines common things that can be customized for a Spark driver or executor pod.
TODO: investigate if we should use v1.PodSpec and limit what can be set instead.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>template</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#podtemplatespec-v1-core">
Kubernetes core/v1.PodTemplateSpec
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Template is a pod template that can be used to define the driver or executor pod configurations that Spark configurations do not support.
Spark version &gt;= 3.0.0 is required.
Ref: <a href="https://spark.apache.org/docs/latest/running-on-kubernetes.html#pod-template">https://spark.apache.org/docs/latest/running-on-kubernetes.html#pod-template</a>.</p>
</td>
</tr>
<tr>
<td>
<code>cores</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>Cores maps to <code>spark.driver.cores</code> or <code>spark.executor.cores</code> for the driver and executors, respectively.</p>
</td>
</tr>
<tr>
<td>
<code>coreLimit</code><br/>
<em>
string
</em>
</td>
<td>
<p>CoreLimit specifies a hard limit on CPU cores for the pod.
Optional</p>
</td>
</tr>
<tr>
<td>
<code>memory</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Memory is the amount of memory to request for the pod.</p>
</td>
</tr>
<tr>
<td>
<code>memoryLimit</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>MemoryLimit overrides the memory limit of the pod.</p>
</td>
</tr>
<tr>
<td>
<code>memoryOverhead</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>MemoryOverhead is the amount of off-heap memory to allocate in cluster mode, in MiB unless otherwise specified.</p>
</td>
</tr>
<tr>
<td>
<code>gpu</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.GPUSpec">
GPUSpec
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>GPU specifies GPU requirement for the pod.</p>
</td>
</tr>
<tr>
<td>
<code>image</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Image is the container image to use. Overrides Spec.Image if set.</p>
</td>
</tr>
<tr>
<td>
<code>configMaps</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.NamePath">
[]NamePath
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>ConfigMaps carries information of other ConfigMaps to add to the pod.</p>
</td>
</tr>
<tr>
<td>
<code>secrets</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.SecretInfo">
[]SecretInfo
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Secrets carries information of secrets to add to the pod.</p>
</td>
</tr>
<tr>
<td>
<code>env</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#envvar-v1-core">
[]Kubernetes core/v1.EnvVar
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Env carries the environment variables to add to the pod.</p>
</td>
</tr>
<tr>
<td>
<code>envVars</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>EnvVars carries the environment variables to add to the pod.
Deprecated. Consider using <code>env</code> instead.</p>
</td>
</tr>
<tr>
<td>
<code>envFrom</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#envfromsource-v1-core">
[]Kubernetes core/v1.EnvFromSource
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>EnvFrom is a list of sources to populate environment variables in the container.</p>
</td>
</tr>
<tr>
<td>
<code>envSecretKeyRefs</code><br/>
<em>
<a href="#sparkoperator.k8s.io/v1beta2.NameKey">
map[string]github.com/kubeflow/spark-operator/v2/api/v1beta2.NameKey
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>EnvSecretKeyRefs holds a mapping from environment variable names to SecretKeyRefs.
Deprecated. Consider using <code>env</code> instead.</p>
</td>
</tr>
<tr>
<td>
<code>labels</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Labels are the Kubernetes labels to be added to the pod.</p>
</td>
</tr>
<tr>
<td>
<code>annotations</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>Annotations are the Kubernetes annotations to be added to the pod.</p>
</td>
</tr>
<tr>
<td>
<code>volumeMounts</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#volumemount-v1-core">
[]Kubernetes core/v1.VolumeMount
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>VolumeMounts specifies the volumes listed in &ldquo;.spec.volumes&rdquo; to mount into the main container&rsquo;s filesystem.</p>
</td>
</tr>
<tr>
<td>
<code>affinity</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#affinity-v1-core">
Kubernetes core/v1.Affinity
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Affinity specifies the affinity/anti-affinity settings for the pod.</p>
</td>
</tr>
<tr>
<td>
<code>tolerations</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#toleration-v1-core">
[]Kubernetes core/v1.Toleration
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Tolerations specifies the tolerations listed in &ldquo;.spec.tolerations&rdquo; to be applied to the pod.</p>
</td>
</tr>
<tr>
<td>
<code>podSecurityContext</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#podsecuritycontext-v1-core">
Kubernetes core/v1.PodSecurityContext
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>PodSecurityContext specifies the PodSecurityContext to apply.</p>
</td>
</tr>
<tr>
<td>
<code>securityContext</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#securitycontext-v1-core">
Kubernetes core/v1.SecurityContext
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>SecurityContext specifies the container&rsquo;s SecurityContext to apply.</p>
</td>
</tr>
<tr>
<td>
<code>schedulerName</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>SchedulerName specifies the scheduler that will be used for scheduling</p>
</td>
</tr>
<tr>
<td>
<code>sidecars</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#container-v1-core">
[]Kubernetes core/v1.Container
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>Sidecars is a list of sidecar containers that run along side the main Spark container.</p>
</td>
</tr>
<tr>
<td>
<code>initContainers</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#container-v1-core">
[]Kubernetes core/v1.Container
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>InitContainers is a list of init-containers that run to completion before the main Spark container.</p>
</td>
</tr>
<tr>
<td>
<code>hostNetwork</code><br/>
<em>
bool
</em>
</td>
<td>
<em>(Optional)</em>
<p>HostNetwork indicates whether to request host networking for the pod or not.</p>
</td>
</tr>
<tr>
<td>
<code>nodeSelector</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>NodeSelector is the Kubernetes node selector to be added to the driver and executor pods.
This field is mutually exclusive with nodeSelector at SparkApplication level (which will be deprecated).</p>
</td>
</tr>
<tr>
<td>
<code>dnsConfig</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#poddnsconfig-v1-core">
Kubernetes core/v1.PodDNSConfig
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>DnsConfig dns settings for the pod, following the Kubernetes specifications.</p>
</td>
</tr>
<tr>
<td>
<code>terminationGracePeriodSeconds</code><br/>
<em>
int64
</em>
</td>
<td>
<em>(Optional)</em>
<p>Termination grace period seconds for the pod</p>
</td>
</tr>
<tr>
<td>
<code>serviceAccount</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ServiceAccount is the name of the custom Kubernetes service account used by the pod.</p>
</td>
</tr>
<tr>
<td>
<code>hostAliases</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#hostalias-v1-core">
[]Kubernetes core/v1.HostAlias
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>HostAliases settings for the pod, following the Kubernetes specifications.</p>
</td>
</tr>
<tr>
<td>
<code>shareProcessNamespace</code><br/>
<em>
bool
</em>
</td>
<td>
<em>(Optional)</em>
<p>ShareProcessNamespace settings for the pod, following the Kubernetes specifications.</p>
</td>
</tr>
</tbody>
</table>
<h3 id="sparkoperator.k8s.io/v1beta2.SparkUIConfiguration">SparkUIConfiguration
</h3>
<p>
(<em>Appears on:</em><a href="#sparkoperator.k8s.io/v1beta2.SparkApplicationSpec">SparkApplicationSpec</a>)
</p>
<div>
<p>SparkUIConfiguration is for driver UI specific configuration parameters.</p>
</div>
<table>
<thead>
<tr>
<th>Field</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td>
<code>servicePort</code><br/>
<em>
int32
</em>
</td>
<td>
<em>(Optional)</em>
<p>ServicePort allows configuring the port at service level that might be different from the targetPort.
TargetPort should be the same as the one defined in spark.ui.port</p>
</td>
</tr>
<tr>
<td>
<code>servicePortName</code><br/>
<em>
string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ServicePortName allows configuring the name of the service port.
This may be useful for sidecar proxies like Envoy injected by Istio which require specific ports names to treat traffic as proper HTTP.
Defaults to spark-driver-ui-port.</p>
</td>
</tr>
<tr>
<td>
<code>serviceType</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#servicetype-v1-core">
Kubernetes core/v1.ServiceType
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>ServiceType allows configuring the type of the service. Defaults to ClusterIP.</p>
</td>
</tr>
<tr>
<td>
<code>serviceAnnotations</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ServiceAnnotations is a map of key,value pairs of annotations that might be added to the service object.</p>
</td>
</tr>
<tr>
<td>
<code>serviceLabels</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>ServiceLabels is a map of key,value pairs of labels that might be added to the service object.</p>
</td>
</tr>
<tr>
<td>
<code>ingressAnnotations</code><br/>
<em>
map[string]string
</em>
</td>
<td>
<em>(Optional)</em>
<p>IngressAnnotations is a map of key,value pairs of annotations that might be added to the ingress object. i.e. specify nginx as ingress.class</p>
</td>
</tr>
<tr>
<td>
<code>ingressTLS</code><br/>
<em>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.24/#ingresstls-v1-networking">
[]Kubernetes networking/v1.IngressTLS
</a>
</em>
</td>
<td>
<em>(Optional)</em>
<p>TlsHosts is useful If we need to declare SSL certificates to the ingress object</p>
</td>
</tr>
</tbody>
</table>
<hr/>
<p><em>
Generated with <code>gen-crd-api-reference-docs</code>.
</em></p>
