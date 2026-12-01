package com.osztech.dataflow;

import org.apache.beam.sdk.extensions.gcp.options.GcpOptions;
import org.apache.beam.runners.dataflow.options.DataflowPipelineDebugOptions;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.Validation;

public interface Options extends GcpOptions, DataflowPipelineDebugOptions {

    @Description("the job mode required to run dataflow as a streaming or batch pipeline")
    @Validation.Required
    String getJobMode();
    void setJobMode(String jobMode);

    @Description("The pubsub topic")
    @Validation.Required
    String getPubsubTopic();
    void setPubsubTopic(String pubsubTopic);

}
