package com.osztech.stream;

import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.StreamingOptions;
import com.osztech.dataflow.Options;
import org.apache.beam.sdk.options.Validation;

public interface StreamOptions extends Options, StreamingOptions {

    @Description("Will revert to subscriptions to 2 hours before the start date.")
    @Validation.Required
    @Default.Boolean(true)
    Boolean getEnableReplaySubscription();

    void setEnableReplaySubscription(Boolean value);
    @Description("Start date for the job, messages received before this date will be filtered out")
    @Validation.Required
    String getStartDate();

    void setStartDate(String value);
}

