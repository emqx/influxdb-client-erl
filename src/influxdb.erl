%%--------------------------------------------------------------------
%% Copyright (c) 2020-2021 EMQ Technologies Co., Ltd. All Rights Reserved.
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%--------------------------------------------------------------------
-module(influxdb).
-include("influxdb.hrl").

-export([ start_client/1
        , update_precision/2
        , update_bucket/2
        , is_alive/1
        , is_alive/2
        , write/2
        , write/3
        , write_async/3
        , write_async/4
        , check_auth/1
        , stop_client/1]).

-spec(start_client(list()) -> {ok, Client :: map()} | {error, {already_started, Client :: map()}} | {error, Reason :: term()}).
start_client(Options0) ->
    case validate_client_precision(Options0) of
        ok ->
            start_client_1(Options0);
        {error, _} = Error ->
            Error
    end.

start_client_1(Options0) ->
    Pool = proplists:get_value(pool, Options0),
    Protocol = proplists:get_value(protocol, Options0, http),
    Client = #{
        pool => Pool,
        protocol => Protocol
    },
    Options = lists:keydelete(protocol, 1, lists:keydelete(pool, 1, Options0)),
    case Protocol of
        http ->
            case ehttpc_sup:start_pool(Pool, Options) of
                {ok, _} ->
                    ClientOptions = http_clients_options(Options),
                    {ok, maps:merge(ClientOptions, Client)};
                {error, {already_started, _}} ->
                    ClientOptions = http_clients_options(Options),
                    {error, {already_started, maps:merge(ClientOptions, Client)}};
                {error, Reason} ->
                    {error, Reason}
            end;
        udp ->
            case ecpool:start_sup_pool(Pool, influxdb_worker_udp, Options) of
                {ok, _} ->
                    {ok, Client};
                {error, {already_started, _}} ->
                    {error, {already_started, Client}};
                {error, Reason} ->
                    {error, Reason}
            end
    end.

-spec update_precision(Client :: map(), precision_option()) -> Client :: map().
update_precision(#{protocol := http, opts := Opts0} = Client, Precision) ->
    Version = proplists:get_value(version, Opts0, v1),
    assert_precision(Version, Precision),
    Opts1 = [{precision, Precision} | proplists:delete(precision, Opts0)],
    Client#{
        path => write_path(Version, Opts1),
        auth_path => auth_path(Version, Opts1),
        opts => Opts1
    };
update_precision(#{protocol := udp} = Client, _Precision) ->
    Client.

%% @doc Rebuild the client with a different bucket (v2) or database (v1/v3)
%% so that writes can be routed to a per-message bucket.
-spec update_bucket(Client :: map(), Bucket :: binary() | string() | atom()) -> Client :: map().
update_bucket(#{protocol := http, opts := Opts0} = Client, Bucket) ->
    Version = proplists:get_value(version, Opts0, v1),
    assert_precision(Version, proplists:get_value(precision, Opts0, undefined)),
    Opts1 = set_bucket_option(Version, Opts0, Bucket),
    Client#{
        path => write_path(Version, Opts1),
        auth_path => auth_path(Version, Opts1),
        opts => Opts1
    };
update_bucket(#{protocol := udp} = Client, _Bucket) ->
    Client.

set_bucket_option(v2, Opts, Bucket) ->
    [{bucket, Bucket} | proplists:delete(bucket, Opts)];
set_bucket_option(_Version, Opts, Bucket) ->
    [{database, Bucket} | proplists:delete(database, Opts)].

-spec(is_alive(Client :: map()) -> true | false).
is_alive(Client) ->
    is_alive(Client, false).

-spec(is_alive(Client :: map(), ReturnReason :: boolean()) -> true | false | {false, Reason :: term()}).
is_alive(#{protocol := Protocol} = Client, ReturnReason) ->
    case Protocol of
        http ->
            influxdb_http:is_alive(Client, ReturnReason);
        udp ->
            true
    end.

-spec(write(Client, Points) -> ok | {error, term()}
when Client :: map(),
     Points :: [Point],
     Point :: #{measurement => atom() | binary() | list(),
                tags => map(),
                fields => map(),
                timestamp => integer()}
            | binary()).
write(#{protocol := Protocol} = Client, Points) ->
    try
        case Protocol of
            http ->
                influxdb_http:write(Client, influxdb_line:encode(Points));
            udp ->
                influxdb_udp:write(Client, influxdb_line:encode(Points))
         end
    catch E:R:S ->
        logger:error("[InfluxDB] Encode ~0p failed: ~0p ~0p ~p", [Points, E, R, S]),
        {error, R}
    end.

-spec check_auth(Client :: map()) -> ok | {error, not_authorized} | {error, term()}.
check_auth(#{protocol := Protocol} = Client) ->
    case Protocol of
        http ->
            influxdb_http:check_auth(Client);
        udp ->
            ok
    end.

-spec(write(Client, Key, Points) -> ok | {error, term()}
when Client :: map(),
     Key :: any(),
     Points :: [Point],
     Point :: #{measurement => atom() | binary() | list(),
                tags => map(),
                fields => map(),
                timestamp => integer()}
            | binary()).
write(#{protocol := Protocol} = Client, Key, Points) ->
    try
        case Protocol of
            http ->
                influxdb_http:write(Client, Key, influxdb_line:encode(Points));
            udp ->
                influxdb_udp:write(Client, Key, influxdb_line:encode(Points))
         end
    catch E:R:S ->
        logger:error("[InfluxDB] Encode ~0p failed: ~0p ~0p ~p", [Points, E, R, S]),
        {error, R}
    end.

-spec(write_async(Client, Points, {ReplayFun, Args}) -> {ok, pid()} | {error, term()}
when Client :: map(),
     Points :: [Point],
     Point :: #{measurement => atom() | binary() | list(),
                tags => map(),
                fields => map(),
                timestamp => integer()}
            | binary(),
     ReplayFun :: function(),
     Args :: list()).
write_async(#{protocol := Protocol} = Client, Points, {ReplayFun, Args}) ->
    try
        case Protocol of
            http ->
                influxdb_http:write_async(Client, influxdb_line:encode(Points), {ReplayFun, Args});
            udp ->
                {error, udp_async_mode_not_supported}
         end
    catch E:R:S ->
        logger:error("[InfluxDB] Encode ~0p failed: ~0p ~0p ~p", [Points, E, R, S]),
        {error, R}
    end.

-spec(write_async(Client, Key, Points, {ReplayFun, Args}) -> ok | {error, term()}
when Client :: map(),
     Key :: any(),
     Points :: [Point],
     Point :: #{measurement => atom() | binary() | list(),
                tags => map(),
                fields => map(),
                timestamp => integer()}
            | binary(),
     ReplayFun :: function(),
     Args :: list()).
write_async(#{protocol := Protocol} = Client, Key, Points, {ReplayFun, Args}) ->
    try
        case Protocol of
            http ->
                influxdb_http:write_async(Client, Key, influxdb_line:encode(Points), {ReplayFun, Args});
            udp ->
                {error, udp_async_mode_not_supported}
         end
    catch E:R:S ->
        logger:error("[InfluxDB] Encode ~0p failed: ~0p ~0p ~p", [Points, E, R, S]),
        {error, R}
    end.

-spec(stop_client(Client :: map()) -> ok | term()).
stop_client(#{pool := Pool, protocol := Protocol}) ->
    case Protocol of
        http ->
            ehttpc_sup:stop_pool(Pool);
        udp ->
            ecpool:stop_sup_pool(Pool)
    end.

validate_client_precision(Options) ->
    case proplists:get_value(protocol, Options, http) of
        http ->
            Version = proplists:get_value(version, Options, v1),
            validate_precision(Version, proplists:get_value(precision, Options, undefined));
        udp ->
            ok
    end.

assert_precision(Version, Precision) ->
    case valid_precision(Version, precision_key(Precision)) of
        true -> ok;
        false -> error({unsupported_precision, Version, Precision})
    end.

validate_precision(Version, Precision) ->
    case valid_precision(Version, precision_key(Precision)) of
        true -> ok;
        false -> {error, {unsupported_precision, Version, Precision}}
    end.

valid_precision(_Version, undefined) ->
    true;
valid_precision(v1, Precision) ->
    lists:member(Precision, [ns, us, ms, s, m, h, u, n]);
valid_precision(v2, Precision) ->
    lists:member(Precision, [ns, us, ms, s]);
valid_precision(v3, Precision) ->
    lists:member(Precision, [auto, ns, us, ms, s]);
valid_precision(_Version, _Precision) ->
    false.

precision_key(Precision) when is_atom(Precision) ->
    Precision;
precision_key(Precision) when is_binary(Precision) ->
    precision_name(Precision);
precision_key(Precision) when is_list(Precision) ->
    try unicode:characters_to_binary(Precision) of
        Binary when is_binary(Binary) -> precision_name(Binary);
        _ -> invalid
    catch
        _:_ -> invalid
    end.

precision_name(<<"auto">>) -> auto;
precision_name(<<"second">>) -> s;
precision_name(<<"millisecond">>) -> ms;
precision_name(<<"microsecond">>) -> us;
precision_name(<<"nanosecond">>) -> ns;
precision_name(<<"s">>) -> s;
precision_name(<<"ms">>) -> ms;
precision_name(<<"us">>) -> us;
precision_name(<<"u">>) -> us;
precision_name(<<"ns">>) -> ns;
precision_name(<<"n">>) -> ns;
precision_name(<<"m">>) -> m;
precision_name(<<"h">>) -> h;
precision_name(_) -> invalid.

%%%-------------------------------------------------------------------
%%% internal function
%%%-------------------------------------------------------------------

http_clients_options(Options) ->
    Version = proplists:get_value(version, Options, v1),
    Path = write_path(Version, Options),
    AuthPath = auth_path(Version, Options),
    Headers = header(Version, Options),
    PoolType = proplists:get_value(pool_type, Options, random),
    #{
        path => Path,
        auth_path => AuthPath,
        headers => Headers,
        version => Version,
        pool_type => PoolType,
        opts => Options
    }.

write_path(Version, Options) ->
    BasePath = write_path(Version),
    RawParams = [],
    path(BasePath, RawParams, Version, Options).

auth_path(v1, Options) ->
    BasePath = "/query",
    %% No query parameter — we only need credential validation.
    %% InfluxDB returns 401 for bad credentials, 400 for missing "q" param
    %% (which means credentials are valid).
    RawParams = [],
    path(BasePath, RawParams, v1, Options);
auth_path(v2, _Options) ->
    %% v2/v3 check_auth uses dedicated endpoints in influxdb_http,
    %% no auth_path needed.
    undefined;
auth_path(v3, _Options) ->
    undefined.

path(BasePath, RawParams, Version, Options) ->
    List0 = qs_list(Version, Options),
    FoldlFun =
        fun({K1, K2}, Acc) ->
            case proplists:get_value(K2, Options) of
                undefined -> Acc;
                Val -> [{str(K1), str(Val)} | Acc]
            end
        end,
    List = lists:foldl(FoldlFun, RawParams, List0),
    case length(List) of
        0 ->
            BasePath;
        _ ->
            BasePath ++ "?" ++ uri_string:compose_query(List)
    end.

qs_list(v1, Options) ->
    BaseParams =
        [
            {"db", database},
            {"precision", precision}
        ],
    case v1_auth_transport(Options) of
        query_string ->
            BaseParams ++ [{"u", username}, {"p", password}];
        header ->
            BaseParams
    end;
qs_list(v2, _Options) ->
    [
        {"org", org},
        {"bucket", bucket},
        {"precision", precision}
    ];
qs_list(v3, _Options) ->
    [
        {"db", database},
        {"precision", precision}
    ].

write_path(v1) -> "/write";
write_path(v2) -> "/api/v2/write";
write_path(v3) -> "/api/v3/write_lp".

header(v1, Options) ->
    Headers = [{<<"Content-type">>, <<"text/plain; charset=utf-8">>}],
    case v1_auth_transport(Options) of
        header -> maybe_add_basic_auth_header(Headers, Options);
        query_string -> Headers
    end;
header(v2, Options) ->
    Token = proplists:get_value(token, Options, <<"">>),
    [{<<"Authorization">>, <<"Token ", Token/binary>>}, {<<"Content-type">>, <<"text/plain; charset=utf-8">>}];
header(v3, Options) ->
    Token = proplists:get_value(token, Options, <<"">>),
    [{<<"Authorization">>, <<"Bearer ", Token/binary>>}, {<<"Content-type">>, <<"text/plain; charset=utf-8">>}].


str(A) when is_atom(A) -> atom_to_list(A);
str(B) when is_binary(B) ->
    %% Decode UTF-8 into Unicode codepoints so that uri_string:compose_query/1
    %% percent-encodes each character exactly once. binary_to_list/1 would treat
    %% each byte as a Latin-1 codepoint and double-encode non-ASCII bucket/
    %% database names, e.g. `中` -> `%C3%A4%C2%B8%C2%AD` instead of `%E4%B8%AD`.
    %% Fall back to raw bytes for input that is not valid UTF-8.
    case unicode:characters_to_list(B) of
        {error, Converted, Rest} -> Converted ++ binary_to_list(Rest);
        Chars -> Chars
    end;
str(L) when is_list(L) -> L.

maybe_add_basic_auth_header(Headers, Options) ->
    case basic_auth_value(Options) of
        undefined -> Headers;
        Authorization -> [{<<"Authorization">>, Authorization} | Headers]
    end.

basic_auth_value(Options) ->
    case {proplists:get_value(username, Options), proplists:get_value(password, Options)} of
        {undefined, undefined} ->
            undefined;
        {Username, Password} ->
            Encoded = base64:encode(
                iolist_to_binary([to_binary_or_empty(Username), <<":">>, to_binary_or_empty(Password)])
            ),
            <<"Basic ", Encoded/binary>>
    end.

to_binary(Value) when is_binary(Value) -> Value;
to_binary(Value) when is_list(Value) -> unicode:characters_to_binary(Value);
to_binary(Value) when is_atom(Value) -> atom_to_binary(Value, utf8).

to_binary_or_empty(undefined) -> <<>>;
to_binary_or_empty(Value) -> to_binary(Value).

v1_auth_transport(Options) ->
    proplists:get_value(v1_auth_transport, Options, header).

%%===================================================================
%% eunit tests
%%===================================================================

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

auth_path_v1_no_show_databases_test() ->
    Options = [{database, "mydb"}, {username, "user"}, {password, "pass"}],
    Path = auth_path(v1, Options),
    %% auth_path must NOT contain "show databases" or any "q=" parameter
    ?assertNotEqual(nomatch, string:find(Path, "/query")),
    ?assertEqual(nomatch, string:find(Path, "show")),
    ?assertEqual(nomatch, string:find(Path, "SHOW")),
    ?assertEqual(nomatch, string:find(Path, "q=")),
    %% and must not leak credentials into the query string
    ?assertEqual(nomatch, string:find(Path, "u=user")),
    ?assertEqual(nomatch, string:find(Path, "p=pass")).

auth_path_v2_undefined_test() ->
    Options = [{token, <<"mytoken">>}, {org, "myorg"}, {bucket, "mybucket"}],
    ?assertEqual(undefined, auth_path(v2, Options)).

auth_path_v3_undefined_test() ->
    Options = [{token, <<"mytoken">>}, {database, "mydb"}],
    ?assertEqual(undefined, auth_path(v3, Options)).

http_clients_options_v1_no_show_databases_test() ->
    Options = [{version, v1}, {database, "mydb"}, {username, "user"}, {password, "pass"}],
    #{auth_path := AuthPath} = http_clients_options(Options),
    ?assertNotEqual(nomatch, string:find(AuthPath, "/query")),
    ?assertEqual(nomatch, string:find(AuthPath, "show")),
    ?assertEqual(nomatch, string:find(AuthPath, "q=")).

v1_paths_do_not_include_ping_auth_params_test() ->
    Options = [{version, v1}, {database, "mydb"}, {username, "user"}, {password, "pass"}],
    #{path := WritePath, auth_path := AuthPath} = http_clients_options(Options),
    ?assertNotEqual(nomatch, string:find(WritePath, "/write")),
    ?assertNotEqual(nomatch, string:find(WritePath, "db=mydb")),
    ?assertEqual(nomatch, string:find(WritePath, "u=")),
    ?assertEqual(nomatch, string:find(WritePath, "p=")),
    ?assertNotEqual(nomatch, string:find(AuthPath, "/query")),
    ?assertEqual(nomatch, string:find(AuthPath, "u=")),
    ?assertEqual(nomatch, string:find(AuthPath, "p=")).

v1_query_string_auth_transport_uses_url_credentials_test() ->
    Options =
        [ {version, v1}
        , {database, "mydb"}
        , {username, "user"}
        , {password, "pass"}
        , {v1_auth_transport, query_string}
        ],
    #{path := WritePath, auth_path := AuthPath, headers := Headers} = http_clients_options(Options),
    ?assertNotEqual(nomatch, string:find(WritePath, "/write")),
    ?assertNotEqual(nomatch, string:find(WritePath, "db=mydb")),
    ?assertNotEqual(nomatch, string:find(WritePath, "u=user")),
    ?assertNotEqual(nomatch, string:find(WritePath, "p=pass")),
    ?assertNotEqual(nomatch, string:find(AuthPath, "/query")),
    ?assertNotEqual(nomatch, string:find(AuthPath, "u=user")),
    ?assertNotEqual(nomatch, string:find(AuthPath, "p=pass")),
    ?assertNot(lists:keymember(<<"Authorization">>, 1, Headers)).

v1_header_uses_basic_auth_test() ->
    Options = [{username, <<"user">>}, {password, <<"pass">>}],
    Headers = header(v1, Options),
    ?assert(lists:member(
        {<<"Authorization">>, <<"Basic dXNlcjpwYXNz">>},
        Headers
    )).

v1_header_supports_username_without_password_test() ->
    Headers = header(v1, [{username, <<"user">>}]),
    ?assert(lists:member(
        {<<"Authorization">>, <<"Basic dXNlcjo=">>},
        Headers
    )).

v1_header_supports_password_without_username_test() ->
    Headers = header(v1, [{password, <<"pass">>}]),
    ?assert(lists:member(
        {<<"Authorization">>, <<"Basic OnBhc3M=">>},
        Headers
    )).

v2_header_does_not_include_basic_auth_test() ->
    Options = [{token, <<"tok">>}, {username, <<"user">>}, {password, <<"pass">>}],
    Headers = header(v2, Options),
    AuthorizationHeaders = [Value || {Key, Value} <- Headers, Key =:= <<"Authorization">>],
    ?assertEqual([<<"Token tok">>], AuthorizationHeaders).

v3_header_does_not_include_basic_auth_test() ->
    Options = [{token, <<"tok">>}, {username, <<"user">>}, {password, <<"pass">>}],
    Headers = header(v3, Options),
    AuthorizationHeaders = [Value || {Key, Value} <- Headers, Key =:= <<"Authorization">>],
    ?assertEqual([<<"Bearer tok">>], AuthorizationHeaders).

v1_is_alive_with_ping_auth_enabled_test() ->
    application:ensure_all_started(influxdb),
    ListenSocket = ping_auth_server_start(<<"Authorization: Basic dXNlcjpwYXNz\r\n">>),
    {ok, {_Addr, Port}} = inet:sockname(ListenSocket),
    Options =
        [ {host, "127.0.0.1"}
        , {port, Port}
        , {protocol, http}
        , {https_enabled, false}
        , {pool, pool_name("ping_auth_good")}
        , {pool_size, 1}
        , {pool_type, random}
        , {username, <<"user">>}
        , {password, <<"pass">>}
        , {database, <<"mydb">>}
        , {ping_with_auth, true}
        , {version, v1}
        ],
    {ok, Client} = influxdb:start_client(Options),
    try
        ?assertEqual(true, influxdb:is_alive(Client))
    after
        ok = influxdb:stop_client(Client)
        end.

v1_is_alive_accepts_verbose_ping_auth_response_test() ->
    application:ensure_all_started(influxdb),
    ListenSocket = ping_auth_server_start(<<"Authorization: Basic dXNlcjpwYXNz\r\n">>, <<"HTTP/1.1 200 OK\r\n">>),
    {ok, {_Addr, Port}} = inet:sockname(ListenSocket),
    Options =
        [ {host, "127.0.0.1"}
        , {port, Port}
        , {protocol, http}
        , {https_enabled, false}
        , {pool, pool_name("ping_auth_verbose")}
        , {pool_size, 1}
        , {pool_type, random}
        , {username, <<"user">>}
        , {password, <<"pass">>}
        , {database, <<"mydb">>}
        , {ping_with_auth, true}
        , {version, v1}
        ],
    {ok, Client} = influxdb:start_client(Options),
    try
        ?assertEqual(true, influxdb:is_alive(Client))
    after
        ok = influxdb:stop_client(Client)
    end.

v1_is_alive_defaults_to_legacy_ping_test() ->
    application:ensure_all_started(influxdb),
    ListenSocket = auth_header_ping_server_start(undefined),
    {ok, {_Addr, Port}} = inet:sockname(ListenSocket),
    Options =
        [ {host, "127.0.0.1"}
        , {port, Port}
        , {protocol, http}
        , {https_enabled, false}
        , {pool, pool_name("ping_legacy")}
        , {pool_size, 1}
        , {pool_type, random}
        , {username, <<"user">>}
        , {password, <<"pass">>}
        , {database, <<"mydb">>}
        , {version, v1}
        ],
    {ok, Client} = influxdb:start_client(Options),
    try
        ?assertEqual(true, influxdb:is_alive(Client))
    after
        ok = influxdb:stop_client(Client)
    end.

v1_is_alive_rejects_bad_ping_auth_when_enabled_test() ->
    application:ensure_all_started(influxdb),
    ListenSocket = ping_auth_server_start(<<"Authorization: Basic dXNlcjpwYXNz\r\n">>),
    {ok, {_Addr, Port}} = inet:sockname(ListenSocket),
    Options =
        [ {host, "127.0.0.1"}
        , {port, Port}
        , {protocol, http}
        , {https_enabled, false}
        , {pool, pool_name("ping_auth_bad")}
        , {pool_size, 1}
        , {pool_type, random}
        , {username, <<"user">>}
        , {password, <<"wrong">>}
        , {database, <<"mydb">>}
        , {ping_with_auth, true}
        , {version, v1}
        ],
    {ok, Client} = influxdb:start_client(Options),
    try
        ?assertMatch({false, _}, influxdb:is_alive(Client, true)),
        ?assertEqual(false, influxdb:is_alive(Client))
    after
        ok = influxdb:stop_client(Client)
    end.

v1_is_alive_with_ping_query_string_transport_enabled_test() ->
    application:ensure_all_started(influxdb),
    ListenSocket = ping_query_auth_server_start(<<"user">>, <<"pass">>),
    {ok, {_Addr, Port}} = inet:sockname(ListenSocket),
    Options =
        [ {host, "127.0.0.1"}
        , {port, Port}
        , {protocol, http}
        , {https_enabled, false}
        , {pool, pool_name("ping_query_auth")}
        , {pool_size, 1}
        , {pool_type, random}
        , {username, <<"user">>}
        , {password, <<"pass">>}
        , {database, <<"mydb">>}
        , {ping_with_auth, true}
        , {v1_auth_transport, query_string}
        , {version, v1}
        ],
    {ok, Client} = influxdb:start_client(Options),
    try
        ?assertEqual(true, influxdb:is_alive(Client))
    after
        ok = influxdb:stop_client(Client)
    end.

v2_is_alive_defaults_to_ping_without_auth_test() ->
    application:ensure_all_started(influxdb),
    ListenSocket = auth_header_ping_server_start(undefined),
    {ok, {_Addr, Port}} = inet:sockname(ListenSocket),
    Options =
        [ {host, "127.0.0.1"}
        , {port, Port}
        , {protocol, http}
        , {https_enabled, false}
        , {pool, pool_name("v2_ping_no_header")}
        , {pool_size, 1}
        , {pool_type, random}
        , {token, <<"tok">>}
        , {version, v2}
        ],
    {ok, Client} = influxdb:start_client(Options),
    try
        ?assertEqual(true, influxdb:is_alive(Client))
    after
        ok = influxdb:stop_client(Client)
    end.

v2_is_alive_with_ping_auth_enabled_test() ->
    application:ensure_all_started(influxdb),
    ListenSocket = auth_header_ping_server_start(<<"Authorization: Token tok\r\n">>),
    {ok, {_Addr, Port}} = inet:sockname(ListenSocket),
    Options =
        [ {host, "127.0.0.1"}
        , {port, Port}
        , {protocol, http}
        , {https_enabled, false}
        , {pool, pool_name("v2_ping_header")}
        , {pool_size, 1}
        , {pool_type, random}
        , {token, <<"tok">>}
        , {ping_with_auth, true}
        , {version, v2}
        ],
    {ok, Client} = influxdb:start_client(Options),
    try
        ?assertEqual(true, influxdb:is_alive(Client))
    after
        ok = influxdb:stop_client(Client)
    end.

v3_is_alive_defaults_to_ping_without_auth_test() ->
    application:ensure_all_started(influxdb),
    ListenSocket = auth_header_ping_server_start(undefined),
    {ok, {_Addr, Port}} = inet:sockname(ListenSocket),
    Options =
        [ {host, "127.0.0.1"}
        , {port, Port}
        , {protocol, http}
        , {https_enabled, false}
        , {pool, pool_name("v3_ping_no_header")}
        , {pool_size, 1}
        , {pool_type, random}
        , {token, <<"tok">>}
        , {database, <<"mydb">>}
        , {version, v3}
        ],
    {ok, Client} = influxdb:start_client(Options),
    try
        ?assertEqual(true, influxdb:is_alive(Client))
    after
        ok = influxdb:stop_client(Client)
    end.

v3_is_alive_with_ping_auth_enabled_test() ->
    application:ensure_all_started(influxdb),
    ListenSocket = auth_header_ping_server_start(<<"Authorization: Bearer tok\r\n">>),
    {ok, {_Addr, Port}} = inet:sockname(ListenSocket),
    Options =
        [ {host, "127.0.0.1"}
        , {port, Port}
        , {protocol, http}
        , {https_enabled, false}
        , {pool, pool_name("v3_ping_header")}
        , {pool_size, 1}
        , {pool_type, random}
        , {token, <<"tok">>}
        , {database, <<"mydb">>}
        , {ping_with_auth, true}
        , {version, v3}
        ],
    {ok, Client} = influxdb:start_client(Options),
    try
        ?assertEqual(true, influxdb:is_alive(Client))
    after
        ok = influxdb:stop_client(Client)
    end.

http_clients_options_v2_auth_path_undefined_test() ->
    Options = [{version, v2}, {token, <<"tok">>}, {org, "org"}, {bucket, "bkt"}],
    #{auth_path := AuthPath} = http_clients_options(Options),
    ?assertEqual(undefined, AuthPath).

http_clients_options_v3_auth_path_undefined_test() ->
    Options = [{version, v3}, {token, <<"tok">>}, {database, "mydb"}],
    #{auth_path := AuthPath} = http_clients_options(Options),
    ?assertEqual(undefined, AuthPath).

client(Options) ->
    maps:merge(
        #{pool => pool_name("test_pool"), protocol => http},
        http_clients_options(Options)
    ).

v3_write_path_includes_precision_test() ->
    Client = client([{version, v3}, {database, "mydb"}, {precision, ms}]),
    Path = maps:get(path, Client),
    ?assertEqual("mydb", query_param(Path, "db")),
    ?assertEqual("ms", query_param(Path, "precision")).

v3_write_path_includes_auto_precision_test() ->
    Client = client([{version, v3}, {database, "mydb"}, {precision, auto}]),
    Path = maps:get(path, Client),
    ?assertEqual("mydb", query_param(Path, "db")),
    ?assertEqual("auto", query_param(Path, "precision")).

update_bucket_v2_test() ->
    Client0 = client([{version, v2}, {org, "org"}, {bucket, "bkt"}, {precision, ms}]),
    Client1 = influxdb:update_bucket(Client0, <<"new_bucket">>),
    Path = maps:get(path, Client1),
    ?assertNotEqual(nomatch, string:find(Path, "/api/v2/write")),
    ?assertNotEqual(nomatch, string:find(Path, "org=org")),
    ?assertNotEqual(nomatch, string:find(Path, "bucket=new_bucket")),
    ?assertNotEqual(nomatch, string:find(Path, "precision=ms")),
    ?assertNotEqual(nomatch, string:find(maps:get(path, Client0), "bucket=bkt")),
    ?assertEqual(nomatch, string:find(maps:get(path, Client0), "bucket=new_bucket")).

update_bucket_v1_test() ->
    Client0 = client([{version, v1}, {database, "mydb"}]),
    Client1 = influxdb:update_bucket(Client0, <<"new_database">>),
    Path = maps:get(path, Client1),
    ?assertNotEqual(nomatch, string:find(Path, "/write")),
    ?assertNotEqual(nomatch, string:find(Path, "db=new_database")),
    ?assertEqual(nomatch, string:find(Path, "db=mydb")).

update_bucket_v3_test() ->
    Client0 = client([{version, v3}, {database, "mydb"}, {precision, ms}]),
    Client1 = influxdb:update_bucket(Client0, <<"new_database">>),
    Path = maps:get(path, Client1),
    ?assertNotEqual(nomatch, string:find(Path, "/api/v3/write_lp")),
    ?assertNotEqual(nomatch, string:find(Path, "db=new_database")),
    ?assertEqual("ms", query_param(Path, "precision")),
    ?assertEqual(nomatch, string:find(Path, "db=mydb")).

update_precision_v3_test() ->
    Client0 = client([{version, v3}, {database, "mydb"}, {precision, ms}]),
    Client1 = influxdb:update_precision(Client0, ns),
    Path = maps:get(path, Client1),
    ?assertEqual("mydb", query_param(Path, "db")),
    ?assertEqual("ns", query_param(Path, "precision")).

predefined_precision_units_by_version_test_() ->
    [
        {"v1 accepts atom microsecond alias",
            ?_assertEqual(
                "u",
                query_param(
                    maps:get(
                        path,
                        influxdb:update_precision(
                            client([{version, v1}, {database, "mydb"}]),
                            u
                        )
                    ),
                    "precision"
                )
            )},
        {"v1 accepts atom nanosecond alias",
            ?_assertEqual(
                "n",
                query_param(
                    maps:get(
                        path,
                        influxdb:update_precision(
                            client([{version, v1}, {database, "mydb"}]),
                            n
                        )
                    ),
                    "precision"
                )
            )},
        {"v1 accepts minute precision",
            ?_assertEqual(
                "m",
                query_param(
                    maps:get(
                        path,
                        influxdb:update_precision(
                            client([{version, v1}, {database, "mydb"}]),
                            m
                        )
                    ),
                    "precision"
                )
            )},
        {"v1 accepts binary hour precision",
            ?_assertEqual(
                "h",
                query_param(
                    maps:get(
                        path,
                        influxdb:update_precision(
                            client([{version, v1}, {database, "mydb"}]),
                            <<"h">>
                        )
                    ),
                    "precision"
                )
            )},
        {"v3 accepts auto precision",
            ?_assertEqual(
                "auto",
                query_param(
                    maps:get(
                        path,
                        influxdb:update_precision(
                            client([{version, v3}, {database, "mydb"}]),
                            auto
                        )
                    ),
                    "precision"
                )
            )},
        {"v3 accepts binary auto precision",
            ?_assertEqual(
                "auto",
                query_param(
                    maps:get(
                        path,
                        influxdb:update_precision(
                            client([{version, v3}, {database, "mydb"}]),
                            <<"auto">>
                        )
                    ),
                    "precision"
                )
            )},
        {"v1 rejects auto precision",
            ?_assertError(
                {unsupported_precision, v1, auto},
                influxdb:update_precision(
                    client([{version, v1}, {database, "mydb"}]),
                    auto
                )
            )},
        {"v2 rejects auto precision",
            ?_assertError(
                {unsupported_precision, v2, auto},
                influxdb:update_precision(
                    client([{version, v2}, {org, "org"}, {bucket, "bkt"}]),
                    auto
                )
            )},
        {"v2 rejects binary auto precision",
            ?_assertError(
                {unsupported_precision, v2, <<"auto">>},
                influxdb:update_precision(
                    client([{version, v2}, {org, "org"}, {bucket, "bkt"}]),
                    <<"auto">>
                )
            )},
        {"v2 rejects minute precision",
            ?_assertError(
                {unsupported_precision, v2, m},
                influxdb:update_precision(
                    client([{version, v2}, {org, "org"}, {bucket, "bkt"}]),
                    m
                )
            )},
        {"v3 rejects minute precision",
            ?_assertError(
                {unsupported_precision, v3, m},
                influxdb:update_precision(
                    client([{version, v3}, {database, "mydb"}]),
                    m
                )
            )}
    ].

v1_atom_precision_aliases_survive_bucket_rebuild_test_() ->
    [
        ?_assertEqual(
            "u",
            query_param(
                maps:get(
                    path,
                    influxdb:update_bucket(
                        client([
                            {version, v1},
                            {database, "mydb"},
                            {precision, u}
                        ]),
                        <<"new_database">>
                    )
                ),
                "precision"
            )
        ),
        ?_assertEqual(
            "n",
            query_param(
                maps:get(
                    path,
                    influxdb:update_bucket(
                        client([
                            {version, v1},
                            {database, "mydb"},
                            {precision, n}
                        ]),
                        <<"new_database">>
                    )
                ),
                "precision"
            )
        )
    ].

start_client_accepts_v1_atom_precision_aliases_test_() ->
    [
        ?_assertEqual("u", start_v1_client_with_precision(u)),
        ?_assertEqual("n", start_v1_client_with_precision(n))
    ].

start_v1_client_with_precision(Precision) ->
    Options = [
        {pool, pool_name("v1_" ++ atom_to_list(Precision))},
        {protocol, http},
        {host, "127.0.0.1"},
        {port, 8086},
        {version, v1},
        {precision, Precision}
    ],
    {ok, Client} = influxdb:start_client(Options),
    try
        query_param(maps:get(path, Client), "precision")
    after
        _ = influxdb:stop_client(Client)
    end.

start_client_validates_precision_test_() ->
    [
        ?_assertEqual(
            {error, {unsupported_precision, v2, auto}},
            start_invalid_precision_client(v2, auto)
        ),
        ?_assertEqual(
            {error, {unsupported_precision, v3, m}},
            start_invalid_precision_client(v3, m)
        )
    ].

start_invalid_precision_client(Version, Precision) ->
    Options = [
        {pool, pool_name(atom_to_list(Version) ++ "_invalid_precision")},
        {protocol, http},
        {version, Version},
        {precision, Precision}
    ],
    case influxdb:start_client(Options) of
        {ok, Client} ->
            _ = influxdb:stop_client(Client),
            {unexpected_start, Version, Precision};
        {error, {already_started, Client}} ->
            _ = influxdb:stop_client(Client),
            {unexpected_already_started, Version, Precision};
        {error, _} = Error ->
            Error
    end.

update_bucket_udp_noop_test() ->
    Client = #{pool => pool_name("test_pool"), protocol => udp},
    ?assertEqual(Client, influxdb:update_bucket(Client, <<"new_bucket">>)).

update_bucket_non_ascii_name_test() ->
    %% Regression: a UTF-8 bucket (v2) or database (v1/v3) name must be
    %% percent-encoded exactly once. Encoding each byte separately produced
    %% `%C3%A4%C2%B8%C2%AD` for `中` instead of `%E4%B8%AD`.
    V2Path = maps:get(
        path,
        influxdb:update_bucket(
            client([{version, v2}, {org, "org"}, {bucket, "bkt"}]),
            <<"中"/utf8>>
        )
    ),
    ?assertNotEqual(nomatch, string:find(V2Path, "bucket=%E4%B8%AD")),
    ?assertEqual(nomatch, string:find(V2Path, "bucket=%C3%A4%C2%B8%C2%AD")),
    V1Path = maps:get(
        path,
        influxdb:update_bucket(
            client([{version, v1}, {database, "mydb"}]),
            <<"数据"/utf8>>
        )
    ),
    ?assertNotEqual(nomatch, string:find(V1Path, "db=%E6%95%B0%E6%8D%AE")),
    ?assertEqual(nomatch, string:find(V1Path, "db=mydb")).

query_param(Path, Key) ->
    Uri = uri_string:parse(Path),
    Query = maps:get(query, Uri, ""),
    proplists:get_value(Key, uri_string:dissect_query(Query)).

ping_auth_server_start(ExpectedAuthorization) ->
    ping_auth_server_start(ExpectedAuthorization, <<"HTTP/1.1 204 No Content\r\n">>).

ping_auth_server_start(ExpectedAuthorization, SuccessStatusLine) ->
    {ok, ListenSocket} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}]),
    spawn_link(fun() -> ping_auth_server_serve(ListenSocket, ExpectedAuthorization, SuccessStatusLine) end),
    ListenSocket.

auth_header_ping_server_start(ExpectedHeader) ->
    {ok, ListenSocket} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}]),
    spawn_link(fun() -> auth_header_ping_server_serve(ListenSocket, ExpectedHeader) end),
    ListenSocket.

ping_query_auth_server_start(ExpectedUser, ExpectedPassword) ->
    {ok, ListenSocket} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}]),
    spawn_link(fun() -> ping_query_auth_server_serve(ListenSocket, ExpectedUser, ExpectedPassword) end),
    ListenSocket.

ping_auth_server_serve(ListenSocket, ExpectedAuthorization, SuccessStatusLine) ->
    {ok, Socket} = gen_tcp:accept(ListenSocket),
    {ok, Request} = gen_tcp:recv(Socket, 0, 5000),
    StatusLine =
        case ping_auth_request_result(Request, ExpectedAuthorization) of
            true -> SuccessStatusLine;
            false -> <<"HTTP/1.1 401 Unauthorized\r\n">>
        end,
    _ = gen_tcp:send(Socket, [StatusLine, <<"Content-Length: 0\r\nConnection: close\r\n\r\n">>]),
    ok = gen_tcp:close(Socket),
    ok = gen_tcp:close(ListenSocket).

auth_header_ping_server_serve(ListenSocket, ExpectedHeader) ->
    {ok, Socket} = gen_tcp:accept(ListenSocket),
    {ok, Request} = gen_tcp:recv(Socket, 0, 5000),
    StatusLine =
        case auth_header_ping_request_result(Request, ExpectedHeader) of
            true -> <<"HTTP/1.1 204 No Content\r\n">>;
            false -> <<"HTTP/1.1 401 Unauthorized\r\n">>
        end,
    _ = gen_tcp:send(Socket, [StatusLine, <<"Content-Length: 0\r\nConnection: close\r\n\r\n">>]),
    ok = gen_tcp:close(Socket),
    ok = gen_tcp:close(ListenSocket).

ping_query_auth_server_serve(ListenSocket, ExpectedUser, ExpectedPassword) ->
    {ok, Socket} = gen_tcp:accept(ListenSocket),
    {ok, Request} = gen_tcp:recv(Socket, 0, 5000),
    StatusLine =
        case ping_query_auth_request_result(Request, ExpectedUser, ExpectedPassword) of
            true -> <<"HTTP/1.1 204 No Content\r\n">>;
            false -> <<"HTTP/1.1 401 Unauthorized\r\n">>
        end,
    _ = gen_tcp:send(Socket, [StatusLine, <<"Content-Length: 0\r\nConnection: close\r\n\r\n">>]),
    ok = gen_tcp:close(Socket),
    ok = gen_tcp:close(ListenSocket).

auth_header_ping_request_result(Request, undefined) ->
    contains(Request, <<"GET /ping HTTP/">>) andalso
        not contains_ci(Request, <<"authorization: ">>);
auth_header_ping_request_result(Request, ExpectedHeader) ->
    contains(Request, <<"GET /ping HTTP/">>) andalso contains_ci(Request, ExpectedHeader).

ping_auth_request_result(Request, undefined) ->
    contains(Request, <<"GET /ping HTTP/">>);
ping_auth_request_result(Request, ExpectedAuthorization) ->
    contains(Request, <<"GET /ping HTTP/">>) andalso
        contains_ci(Request, ExpectedAuthorization) andalso
        not contains(Request, <<"GET /ping?">>) andalso
        not contains_ci(Request, <<"u=">>) andalso
        not contains_ci(Request, <<"p=">>).

ping_query_auth_request_result(Request, ExpectedUser, ExpectedPassword) ->
    contains(Request, <<"GET /ping?">>) andalso
        contains(Request, <<"u=", ExpectedUser/binary>>) andalso
        contains(Request, <<"p=", ExpectedPassword/binary>>) andalso
        not contains_ci(Request, <<"authorization: ">>).

contains(Binary, Pattern) ->
    binary:match(Binary, Pattern) =/= nomatch.

contains_ci(Binary, Pattern) ->
    LowerBinary = string:lowercase(binary_to_list(Binary)),
    LowerPattern = string:lowercase(binary_to_list(Pattern)),
    string:find(LowerBinary, LowerPattern) =/= nomatch.

pool_name(Prefix) ->
    list_to_binary(Prefix ++ "_" ++ integer_to_list(erlang:unique_integer([positive]))).

-endif.
