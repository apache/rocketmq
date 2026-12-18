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

import java.math.BigInteger;
import java.net.InetAddress;
import java.net.UnknownHostException;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.validator.routines.InetAddressValidator;

public class IPAddressUtils {

    private static final String SLASH = "/";

    private static final InetAddressValidator VALIDATOR = InetAddressValidator.getInstance();

    public static boolean isValidIPOrCidr(String ipOrCidr) {
        return isValidIp(ipOrCidr) || isValidCidr(ipOrCidr);
    }

    public static boolean isValidIp(String ip) {
        return VALIDATOR.isValid(ip);
    }

    public static boolean isValidIPv4(String ip) {
        return VALIDATOR.isValidInet4Address(ip);
    }

    public static boolean isValidIPv6(String ip) {
        return VALIDATOR.isValidInet6Address(ip);
    }

    public static boolean isValidCidr(String cidr) {
        return isValidIPv4Cidr(cidr) || isValidIPv6Cidr(cidr);
    }

    public static boolean isValidIPv4Cidr(String cidr) {
        try {
            String[] parts = cidr.split(SLASH);
            if (parts.length != 2 || !isValidIPv4(parts[0])) {
                return false;
            }
            int prefix = Integer.parseInt(parts[1]);
            return prefix >= 0 && prefix <= 32;
        } catch (Exception e) {
            return false;
        }
    }

    public static boolean isValidIPv6Cidr(String cidr) {
        try {
            String[] parts = cidr.split(SLASH);
            if (parts.length != 2 || !isValidIPv6(parts[0])) {
                return false;
            }
            int prefix = Integer.parseInt(parts[1]);
            return prefix >= 0 && prefix <= 128;
        } catch (Exception e) {
            return false;
        }
    }

    public static boolean isIPInRange(String ip, String cidr) {
        if (StringUtils.isBlank(ip) || StringUtils.isBlank(cidr)) {
            return false;
        }
        try {
            String[] parts = cidr.split(SLASH, -1);
            if (parts.length == 1) {
                return ip.equals(cidr) || isSameIpAddress(ip, cidr);
            }
            if (parts.length != 2) {
                return false;
            }
            InetAddress cidrIp = InetAddress.getByName(parts[0]);
            InetAddress targetIp = InetAddress.getByName(ip);
            byte[] cidrBytes = cidrIp.getAddress();
            byte[] ipBytes = targetIp.getAddress();
            if (cidrBytes.length != ipBytes.length) {
                return false;
            }

            int prefixLength = Integer.parseInt(parts[1]);
            int maxPrefixLength = cidrBytes.length * 8;
            if (prefixLength < 0 || prefixLength > maxPrefixLength) {
                return false;
            }

            BigInteger cidrIpBigInt = new BigInteger(1, cidrBytes);
            BigInteger ipBigInt = new BigInteger(1, ipBytes);

            BigInteger mask = BigInteger.valueOf(-1).shiftLeft(maxPrefixLength - prefixLength);
            BigInteger cidrIpLower = cidrIpBigInt.and(mask);
            BigInteger cidrIpUpper = cidrIpLower.add(mask.not());

            return ipBigInt.compareTo(cidrIpLower) >= 0 && ipBigInt.compareTo(cidrIpUpper) <= 0;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Compare two IP literals by address rather than by text, so that equivalent IPv6 forms
     * such as "::1", "0:0:0:0:0:0:0:1" and "[0:0:0:0:0:0:0:1]" are treated as the same address.
     */
    private static boolean isSameIpAddress(String ip, String other) throws UnknownHostException {
        String normalizedIp = ip;
        if (normalizedIp.startsWith("[") && normalizedIp.endsWith("]")) {
            normalizedIp = normalizedIp.substring(1, normalizedIp.length() - 1);
        }
        if (!isValidIp(normalizedIp) || !isValidIp(other)) {
            return false;
        }
        return InetAddress.getByName(normalizedIp).equals(InetAddress.getByName(other));
    }
}
