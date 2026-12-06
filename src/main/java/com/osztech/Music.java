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

Modify and implement the main method to create and complete the dataflow job.
It will work by taking one of 2 options in the jobMode - either a stream or batch option.
Set number of worker threads to a small reasonable number.
Also use the MusicSubscriber class  to seek subscriptions to a particular event date.

Create a pipeline using streamOptions or