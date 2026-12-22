/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.rocketmq.remoting.netty;

import io.netty.handler.ssl.ClientAuth;
import java.lang.reflect.Method;
import java.util.Locale;
import org.junit.Assert;
import org.junit.Test;

public class TlsHelperClientAuthModeTest {

    private static ClientAuth parseClientAuthMode(String authMode) throws Exception {
        Method method = TlsHelper.class.getDeclaredMethod("parseClientAuthMode", String.class);
        method.setAccessible(true);
        return (ClientAuth) method.invoke(null, authMode);
    }

    @Test
    public void testParseClientAuthModeUnderTurkishLocale() throws Exception {
        Locale originLocale = Locale.getDefault();
        try {
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));

            Assert.assertEquals(ClientAuth.OPTIONAL, parseClientAuthMode("optional"));
            Assert.assertEquals(ClientAuth.REQUIRE, parseClientAuthMode("require"));
            Assert.assertEquals(ClientAuth.REQUIRE, parseClientAuthMode("Require"));
            Assert.assertEquals(ClientAuth.REQUIRE, parseClientAuthMode(" require "));
            Assert.assertEquals(ClientAuth.NONE, parseClientAuthMode("none"));
        } finally {
            Locale.setDefault(originLocale);
        }
    }

    @Test
    public void testParseClientAuthModeWithEmptyValue() throws Exception {
        Assert.assertEquals(ClientAuth.NONE, parseClientAuthMode(null));
        Assert.assertEquals(ClientAuth.NONE, parseClientAuthMode(""));
        Assert.assertEquals(ClientAuth.NONE, parseClientAuthMode("   "));
    }
}
