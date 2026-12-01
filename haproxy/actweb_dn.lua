-- HAProxy Lua fetch matching the client certificate subject DN against a list
-- of wildcard patterns, one per line:
--   *  matches any sequence of characters (including '/')
--   ?  matches a single character
--   #  starts a comment line; blank lines are ignored
-- Example:
--   /DC=org/DC=example/OU=Users/CN=jdoe/*
--   /C=XX/O=ExampleCA/O=ExampleInst/OU=Dept9/CN=*
--
-- Load in haproxy.cfg (global section), optionally passing the list file:
--   lua-load /etc/haproxy/actweb_dn.lua /etc/haproxy/actweb-dns.txt
-- Use as:
--   http-request deny unless { lua.actweb_dn_allowed -m bool }
-- The list is read when HAProxy starts, so reload HAProxy after editing it.

local listfile = (table.pack(...))[1] or "/etc/haproxy/actweb-dns.txt"

local function globToPattern(glob)
    -- escape Lua pattern magic characters, then translate the wildcards
    local p = glob:gsub("[%^%$%(%)%%%.%[%]%+%-]", "%%%0")
    p = p:gsub("%*", ".*"):gsub("%?", ".")
    return "^" .. p .. "$"
end

local patterns = {}
local f, err = io.open(listfile, "r")
if not f then
    core.Alert("actweb_dn: cannot read DN list " .. listfile .. ": " .. tostring(err) .. "; denying all")
else
    for line in f:lines() do
        line = line:gsub("^%s+", ""):gsub("%s+$", "")
        if line ~= "" and line:sub(1, 1) ~= "#" then
            patterns[#patterns + 1] = globToPattern(line)
        end
    end
    f:close()
    core.Info("actweb_dn: loaded " .. #patterns .. " DN patterns from " .. listfile)
end

core.register_fetches("actweb_dn_allowed", function(txn)
    local dn = txn.f:ssl_c_s_dn()
    if not dn or dn == "" then
        return false
    end
    for _, p in ipairs(patterns) do
        if dn:find(p) then
            return true
        end
    end
    return false
end)
