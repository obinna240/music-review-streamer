package com.osztech;

import com.osztech.dataflow.Options;
import org.apache.beam.sdk.options.PipelineOptionsFactory;

public class Music {
    public static void main(String[] args) {

        var options = PipelineOptionsFactory.fromArgs()
                .withoutStrictParsing()
                .as(Options.class);

        var jobMode = options.getJobMode();

        if ((!"stream".equalsIgnoreCase(jobMode) && !"backfill".equalsIgnoreCase(jobMode))) {
            var errorMsg = String.format("Unknown job mode %s", jobMode);
            throw new Error(errorMsg);
        }


    }
}