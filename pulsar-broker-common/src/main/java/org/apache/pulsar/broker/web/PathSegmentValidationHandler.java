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
package org.apache.pulsar.broker.web;

import org.eclipse.jetty.http.HttpStatus;
import org.eclipse.jetty.http.UriCompliance;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.util.Callback;

/**
 * Responds with 400 Bad Request to requests whose path, as sent by the client, contains a {@code .} or
 * {@code ..} segment.
 *
 * <p>Jetty resolves such dot segments before routing a request, so the request would otherwise be handled
 * by a different resource than the one in its path. Pulsar REST paths never contain dot segments, and
 * Pulsar's own HTTP clients remove them before sending a request.
 *
 * <p>Use it together with {@link #URI_COMPLIANCE}, which makes Jetty reject percent-encoded dot segments
 * such as {@code %2e%2e}.
 */
public class PathSegmentValidationHandler extends Handler.Wrapper {

    /**
     * Jetty's {@link UriCompliance#LEGACY} mode without {@link UriCompliance.Violation#AMBIGUOUS_PATH_SEGMENT},
     * so that requests with percent-encoded dot segments such as {@code %2e} or {@code %2e%2e} are rejected.
     * Encoded path separators ({@code %2F}) remain allowed.
     */
    public static final UriCompliance URI_COMPLIANCE = UriCompliance.LEGACY.without(
            "LEGACY_WITHOUT_AMBIGUOUS_PATH_SEGMENT", UriCompliance.Violation.AMBIGUOUS_PATH_SEGMENT);

    public PathSegmentValidationHandler(Handler handler) {
        super(handler);
    }

    @Override
    public boolean handle(Request request, Response response, Callback callback) throws Exception {
        if (containsDotSegment(request.getHttpURI().getPath())) {
            Response.writeError(request, response, callback, HttpStatus.BAD_REQUEST_400,
                    "Request path must not contain '.' or '..' segments");
            return true;
        }
        return super.handle(request, response, callback);
    }

    /**
     * Returns true if the given raw request path contains a segment that is exactly {@code .} or {@code ..}.
     */
    static boolean containsDotSegment(String path) {
        if (path == null || path.indexOf('.') < 0) {
            return false;
        }
        int length = path.length();
        int start = 0;
        while (start <= length) {
            int end = path.indexOf('/', start);
            if (end < 0) {
                end = length;
            }
            int segmentLength = end - start;
            if ((segmentLength == 1 || segmentLength == 2) && path.charAt(start) == '.'
                    && (segmentLength == 1 || path.charAt(start + 1) == '.')) {
                return true;
            }
            start = end + 1;
        }
        return false;
    }
}
