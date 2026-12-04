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
package org.apache.rocketmq.common.utils;

import org.junit.Assert;
import org.junit.Test;

import static org.apache.rocketmq.common.utils.NetworkUtil.validCommonInet6Address;

public class IPAddressUtilsTest {

    @Test
    public void isIPInRange() {

        // IPv4 test
        String ipv4Address = "192.168.1.10";
        String ipv4Cidr = "192.168.1.0/24";
        assert IPAddressUtils.isIPInRange(ipv4Address, ipv4Cidr);

        ipv4Address = "192.168.2.10";
        assert !IPAddressUtils.isIPInRange(ipv4Address, ipv4Cidr);

        // IPv6 test
        String ipv6Address = "2001:0db8:85a3:0000:0000:8a2e:0370:7334";
        String ipv6Cidr = "2001:0db8:85a3::/48";
        assert IPAddressUtils.isIPInRange(ipv6Address, ipv6Cidr);

        // Cross-family CIDR must not match
        Assert.assertFalse(IPAddressUtils.isIPInRange("192.168.1.10", "::/64"));
        Assert.assertFalse(IPAddressUtils.isIPInRange("0.0.0.1", "::1/128"));
        Assert.assertFalse(IPAddressUtils.isIPInRange("::1", "0.0.0.0/0"));

        // Prefix length boundaries and invalid prefix lengths
        Assert.assertTrue(IPAddressUtils.isIPInRange("192.168.1.10", "0.0.0.0/0"));
        Assert.assertTrue(IPAddressUtils.isIPInRange("192.168.1.10", "192.168.1.10/32"));
        Assert.assertTrue(IPAddressUtils.isIPInRange("::1", "::1/128"));
        Assert.assertFalse(IPAddressUtils.isIPInRange("192.168.1.10", "192.168.1.0/33"));
        Assert.assertFalse(IPAddressUtils.isIPInRange("192.168.1.10", "192.168.1.0/-1"));
        Assert.assertFalse(IPAddressUtils.isIPInRange("::1", "::/129"));

        // Blank or null inputs
        Assert.assertFalse(IPAddressUtils.isIPInRange(null, null));
        Assert.assertFalse(IPAddressUtils.isIPInRange("", "192.168.1.0/24"));
        Assert.assertFalse(IPAddressUtils.isIPInRange("192.168.1.10", ""));
    }

    @Test
    public void isIPInRangeShouldMatchEquivalentIPv6Literals() {
        // the same IPv6 address can be written in compressed, full or bracketed form
        Assert.assertTrue(IPAddressUtils.isIPInRange("0:0:0:0:0:0:0:1", "::1"));
        Assert.assertTrue(IPAddressUtils.isIPInRange("[0:0:0:0:0:0:0:1]", "::1"));
        Assert.assertTrue(IPAddressUtils.isIPInRange("[2001:db8:0:0:0:0:0:1]", "2001:db8:0:0:0:0:0:1"));
        Assert.assertTrue(IPAddressUtils.isIPInRange("2001:db8:0:0:0:0:0:1", "2001:DB8::1"));

        Assert.assertFalse(IPAddressUtils.isIPInRange("0:0:0:0:0:0:0:2", "::1"));
        Assert.assertFalse(IPAddressUtils.isIPInRange("[0:0:0:0:0:0:0:2]", "::1"));
        Assert.assertFalse(IPAddressUtils.isIPInRange("not-an-ip", "::1"));
        Assert.assertFalse(IPAddressUtils.isIPInRange("192.168.1.10", "192.168.1.11"));
    }

    @Test
    public void isValidCidr() {
        String ipv4Cidr = "192.168.1.0/24";
        String ipv6Cidr = "2001:0db8:1234:5678::/64";
        String invalidCidr = "192.168.1.0";

        assert IPAddressUtils.isValidCidr(ipv4Cidr);
        assert IPAddressUtils.isValidCidr(ipv6Cidr);
        assert !IPAddressUtils.isValidCidr(invalidCidr);
    }

    @Test
    public void isValidCidrShouldRejectNetworkPartThatIsNotAnIpLiteral() {
        Assert.assertFalse(IPAddressUtils.isValidCidr("/24"));
        Assert.assertFalse(IPAddressUtils.isValidCidr("localhost/24"));
        Assert.assertFalse(IPAddressUtils.isValidCidr("192.168.1.0/"));
        Assert.assertFalse(IPAddressUtils.isValidCidr("not-an-ip/64"));
        Assert.assertFalse(IPAddressUtils.isValidCidr("192.168.1.0/24/8"));
    }

    @Test
    public void isValidIPv4Cidr() {
        Assert.assertTrue(IPAddressUtils.isValidIPv4Cidr("0.0.0.0/0"));
        Assert.assertTrue(IPAddressUtils.isValidIPv4Cidr("192.168.1.0/24"));
        Assert.assertTrue(IPAddressUtils.isValidIPv4Cidr("192.168.1.1/32"));

        Assert.assertFalse(IPAddressUtils.isValidIPv4Cidr("192.168.1.0/33"));
        Assert.assertFalse(IPAddressUtils.isValidIPv4Cidr("192.168.1.0/-1"));
        Assert.assertFalse(IPAddressUtils.isValidIPv4Cidr("::1/24"));
        Assert.assertFalse(IPAddressUtils.isValidIPv4Cidr("localhost/24"));
    }

    @Test
    public void isValidIPv6Cidr() {
        Assert.assertTrue(IPAddressUtils.isValidIPv6Cidr("2001:db8::/32"));
        Assert.assertTrue(IPAddressUtils.isValidIPv6Cidr("::1/128"));

        Assert.assertFalse(IPAddressUtils.isValidIPv6Cidr("::1/129"));
        Assert.assertFalse(IPAddressUtils.isValidIPv6Cidr("::1/-1"));
        Assert.assertFalse(IPAddressUtils.isValidIPv6Cidr("192.168.1.0/24"));
        Assert.assertFalse(IPAddressUtils.isValidIPv6Cidr("localhost/64"));
    }

    @Test
    public void isValidIp() {
        String ipv4 = "192.168.1.0";
        String ipv6 = "2001:0db8:85a3:0000:0000:8a2e:0370:7334";
        String invalidIp = "192.168.1.256";
        String ipv4Cidr = "192.168.1.0/24";

        assert IPAddressUtils.isValidIp(ipv4);
        assert IPAddressUtils.isValidIp(ipv6);
        assert !IPAddressUtils.isValidIp(invalidIp);
        assert !IPAddressUtils.isValidIp(ipv4Cidr);
    }

    @Test
    public void isValidIPOrCidr() {
        String ipv4 = "192.168.1.0";
        String ipv6 = "2001:0db8:85a3:0000:0000:8a2e:0370:7334";
        String ipv4Cidr = "192.168.1.0/24";
        String ipv6Cidr = "2001:0db8:1234:5678::/64";
        assert IPAddressUtils.isValidIPOrCidr(ipv4);
        assert IPAddressUtils.isValidIPOrCidr(ipv6);
        assert IPAddressUtils.isValidIPOrCidr(ipv4Cidr);
        assert IPAddressUtils.isValidIPOrCidr(ipv6Cidr);
    }

    @Test
    public void isValidIPv6Common() {
        String ipv6WithoutScope = "2001:0db8:85a3:0000:0000:8a2e:0370:7334";
        assert validCommonInet6Address(ipv6WithoutScope);
        String ipv6WithScope = "2001:0db8:85a3:0000:0000:8a2e:0370:7334%eth0";
        assert validCommonInet6Address(ipv6WithScope);
        String ipv6WithBracketedAndScope = "[2001:0db8:85a3:0000:0000:8a2e:0370:7334%eth0]";
        assert validCommonInet6Address(ipv6WithBracketedAndScope);
        String ipv4 = "192.168.1.0";
        assert !validCommonInet6Address(ipv4);
        String ipv4Cidr = "192.168.1.0/24";
        assert !validCommonInet6Address(ipv4Cidr);
    }

}