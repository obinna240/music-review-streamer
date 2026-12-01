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

        for (int i = 1; i <= 5; i++) {
            //TIP Press <shortcut actionId="Debug"/> to start debugging your code. We have set one <icon src="AllIcons.Debugger.Db_set_breakpoint"/> breakpoint
            // for you, but you can always add more by pressing <shortcut actionId="ToggleLineBreakpoint"/>.
            System.out.println("i = " + i);
        }
    }
}