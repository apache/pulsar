/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.common.functions;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Options while updating the sink.
 */
@Data
@NoArgsConstructor
@Schema(name = "UpdateOptions", description = "Options while updating the sink")
public class UpdateOptionsImpl implements UpdateOptions {
    @Schema(
            description = "Whether or not to update the auth data",
            name = "update-auth-data")
    private boolean updateAuthData = false;

    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @Schema(description = "Apply an explicit function subscription position reset to Latest")
    private boolean resetSubscriptionPosition;
}
