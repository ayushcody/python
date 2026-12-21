# Copyright 2026 The Kubernetes Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import asyncio
import socket
import types
import unittest
from unittest import IsolatedAsyncioTestCase, mock

import aiohttp
from aiohttp import web

from kubernetes.aio.client import Configuration, CoreV1Api
from kubernetes.aio.client.rest import RESTClientObject
from kubernetes.aio.stream import WsApiClient
from kubernetes.aio.utils import keepalive
from kubernetes.aio.utils.keepalive import (
    socket_factory,
    tcp_keepalive_socket_options,
)


# Linux spells the idle time TCP_KEEPIDLE, macOS spells it TCP_KEEPALIVE, and
# some platforms have neither (keepalive.py skips the option there).
IDLE_OPTION = getattr(socket, 'TCP_KEEPIDLE',
                      getattr(socket, 'TCP_KEEPALIVE', None))
needs_idle_option = unittest.skipIf(
    IDLE_OPTION is None, 'platform has no TCP keepalive idle option')

IPV4_STREAM = (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, '',
               ('127.0.0.1', 0))


def fake_socket_module(**names):
    """A stand-in for the socket module exposing only the given names."""

    defaults = {
        'SOL_SOCKET': socket.SOL_SOCKET,
        'SO_KEEPALIVE': socket.SO_KEEPALIVE,
        'IPPROTO_TCP': socket.IPPROTO_TCP,
    }
    defaults.update(names)
    return types.SimpleNamespace(**defaults)


class TestTcpKeepaliveSocketOptions(unittest.TestCase):

    @needs_idle_option
    def test_defaults_match_client_go(self):
        options = tcp_keepalive_socket_options()

        self.assertIn((socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1), options)
        self.assertIn(
            (socket.IPPROTO_TCP, IDLE_OPTION, 30), options)
        self.assertIn(
            (socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 15), options)
        self.assertIn((socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 9), options)

    @needs_idle_option
    def test_custom_timings(self):
        options = tcp_keepalive_socket_options(idle=5, interval=2, count=3)

        self.assertIn((socket.IPPROTO_TCP, IDLE_OPTION, 5), options)
        self.assertIn((socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 2), options)
        self.assertIn((socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 3), options)

    def test_timings_must_be_positive(self):
        for kwargs in ({'idle': 0}, {'interval': 0}, {'count': 0}):
            with self.assertRaises(ValueError):
                tcp_keepalive_socket_options(**kwargs)

    def test_options_are_setsockopt_triples(self):
        for option in tcp_keepalive_socket_options():
            self.assertEqual(3, len(option))
            for item in option:
                self.assertIsInstance(item, int)

    def test_falls_back_to_tcp_keepalive_on_macos(self):
        macos = fake_socket_module(
            TCP_KEEPALIVE=0x10,
            TCP_KEEPINTVL=socket.TCP_KEEPINTVL,
            TCP_KEEPCNT=socket.TCP_KEEPCNT,
        )
        with mock.patch.object(keepalive, 'socket', macos):
            options = tcp_keepalive_socket_options()

        self.assertIn((socket.IPPROTO_TCP, 0x10, 30), options)

    def test_skips_options_the_platform_lacks(self):
        with mock.patch.object(keepalive, 'socket', fake_socket_module()):
            options = tcp_keepalive_socket_options()

        self.assertEqual(
            [(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)], options)


class TestSocketFactory(unittest.TestCase):

    @needs_idle_option
    def test_applies_options_to_the_new_socket(self):
        create_socket = socket_factory(tcp_keepalive_socket_options())

        with create_socket(IPV4_STREAM) as sock:
            self.assertEqual(socket.AF_INET, sock.family)
            self.assertEqual(socket.SOCK_STREAM, sock.type)
            # Boolean options read back as any non-zero value (8 on macOS)
            self.assertNotEqual(
                0, sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE))
            self.assertEqual(
                30, sock.getsockopt(socket.IPPROTO_TCP, IDLE_OPTION))

    def test_calls_setsockopt_for_each_option_in_order(self):
        options = [
            (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1),
            (socket.IPPROTO_TCP, socket.TCP_NODELAY, 1),
        ]
        fake = mock.MagicMock()
        with mock.patch.object(keepalive.socket, 'socket',
                               return_value=fake) as new_socket:
            sock = socket_factory(options)(IPV4_STREAM)

        self.assertIs(fake, sock)
        new_socket.assert_called_once_with(
            family=socket.AF_INET, type=socket.SOCK_STREAM,
            proto=socket.IPPROTO_TCP)
        self.assertEqual(
            [mock.call(*option) for option in options],
            fake.setsockopt.call_args_list)

    def test_closes_the_socket_when_an_option_fails(self):
        fake = mock.MagicMock()
        fake.setsockopt.side_effect = OSError('unsupported option')
        with mock.patch.object(keepalive.socket, 'socket', return_value=fake):
            with self.assertRaises(OSError):
                socket_factory([(1, 2, 3)])(IPV4_STREAM)

        fake.close.assert_called_once_with()


class TestConfigurationKeepAlive(IsolatedAsyncioTestCase):

    async def connector(self, configuration):
        rest_client = RESTClientObject(configuration)
        connector = rest_client._create_connector()
        self.addAsyncCleanup(connector.close)
        return connector

    async def test_off_by_default(self):
        configuration = Configuration()

        self.assertFalse(configuration.keep_alive)
        self.assertIsNone(configuration.socket_options)
        connector = await self.connector(configuration)
        self.assertIsNone(connector._socket_factory)

    async def test_enabled(self):
        configuration = Configuration()
        configuration.keep_alive = True
        connector = await self.connector(configuration)

        options = []
        fake = mock.MagicMock()
        fake.setsockopt.side_effect = lambda *option: options.append(option)
        with mock.patch.object(keepalive.socket, 'socket', return_value=fake):
            connector._socket_factory(IPV4_STREAM)

        self.assertEqual(tcp_keepalive_socket_options(), options)

    async def test_socket_options_win(self):
        configuration = Configuration()
        configuration.keep_alive = True
        configuration.socket_options = [
            (socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)]
        connector = await self.connector(configuration)

        fake = mock.MagicMock()
        with mock.patch.object(keepalive.socket, 'socket', return_value=fake):
            connector._socket_factory(IPV4_STREAM)

        fake.setsockopt.assert_called_once_with(
            socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    async def test_socket_options_are_used_without_keep_alive(self):
        configuration = Configuration(socket_options=[
            (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)])
        connector = await self.connector(configuration)

        self.assertIsNotNone(connector._socket_factory)

    async def test_caller_supplied_connector_is_left_alone(self):
        connector = aiohttp.TCPConnector()
        self.addAsyncCleanup(connector.close)
        configuration = Configuration(
            client_session_kwargs={'connector': connector})
        configuration.keep_alive = True
        session = RESTClientObject(configuration)._create_pool_manager()
        self.addAsyncCleanup(session.close)

        self.assertIs(connector, session.connector)
        self.assertIsNone(session.connector._socket_factory)


class TestKeepAliveOnRealConnection(IsolatedAsyncioTestCase):
    """Checks the options on the socket aiohttp actually connects."""

    async def asyncSetUp(self):
        self.release = asyncio.Event()
        app = web.Application()
        app.router.add_get('/stream', self._stream)
        app.router.add_get(
            '/api/v1/namespaces/default/pods/pod/exec', self._exec)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        site = web.TCPSite(self.runner, '127.0.0.1', 0)
        await site.start()
        self.port = site._server.sockets[0].getsockname()[1]

    async def asyncTearDown(self):
        self.release.set()
        await self.runner.cleanup()

    async def _stream(self, request):
        # Hold the response open, like a watch, so the client socket is
        # still attached to the response when the test inspects it.
        response = web.StreamResponse()
        await response.prepare(request)
        await response.write(b'{}\n')
        await self.release.wait()
        return response

    async def _exec(self, request):
        response = web.WebSocketResponse(protocols=('v4.channel.k8s.io',))
        await response.prepare(request)
        await response.send_bytes(b'\x01ready')
        await self.release.wait()
        await response.close()
        return response

    async def client_socket(self, configuration):
        configuration.host = 'http://127.0.0.1:{}'.format(self.port)
        rest_client = RESTClientObject(configuration)
        self.addAsyncCleanup(rest_client.close)
        response = await rest_client.request(
            'GET', configuration.host + '/stream')
        self.addCleanup(response.response.release)
        transport = response.response.connection.transport
        return transport.get_extra_info('socket')

    async def test_keep_alive_reaches_the_socket(self):
        configuration = Configuration()
        configuration.keep_alive = True

        sock = await self.client_socket(configuration)

        self.assertNotEqual(
            0, sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE))
        if IDLE_OPTION is not None:
            self.assertEqual(
                30, sock.getsockopt(socket.IPPROTO_TCP, IDLE_OPTION))
        if hasattr(socket, 'TCP_KEEPINTVL'):
            self.assertEqual(
                15, sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL))
        if hasattr(socket, 'TCP_KEEPCNT'):
            self.assertEqual(
                9, sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT))
        # asyncio still disables Nagle's algorithm on the transport.
        self.assertNotEqual(
            0, sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY))

    async def test_keep_alive_reaches_the_websocket(self):
        configuration = Configuration(
            host='http://127.0.0.1:{}'.format(self.port))
        configuration.keep_alive = True
        websocket_client = WsApiClient(configuration)
        self.addAsyncCleanup(websocket_client.close)

        stream = await CoreV1Api(
            websocket_client,
        ).connect_get_namespaced_pod_exec_without_preload_content(
            'pod', 'default', command=['sh'], stdout=True,
        )
        async with stream as websocket:
            await websocket.receive()
            sock = websocket.get_extra_info('socket')
            self.assertNotEqual(
                0, sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE))
            self.release.set()

    @needs_idle_option
    async def test_custom_socket_options_reach_the_socket(self):
        configuration = Configuration(socket_options=[
            (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1),
            (socket.IPPROTO_TCP, IDLE_OPTION, 7),
        ])

        sock = await self.client_socket(configuration)

        self.assertEqual(7, sock.getsockopt(socket.IPPROTO_TCP, IDLE_OPTION))

    async def test_default_socket_is_unchanged(self):
        sock = await self.client_socket(Configuration())

        self.assertEqual(
            0, sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE))


if __name__ == "__main__":
    unittest.main()
