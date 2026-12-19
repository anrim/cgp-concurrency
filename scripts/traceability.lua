-- Only traceability titles describe relationships. Leave other links alone.
local relationships = pandoc.List {
    "Addresses", "Delivers", "Implements", "Realizes", "Validates", "Verifies",
}

function Link(link)
    if relationships:includes(link.title) then
        local class = link.title:lower()
        if not link.classes:includes(class) then
            link.classes:insert(class)
            return link
        end
    end
end
