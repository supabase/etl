# TShark fields: TCP stream, handshake type, server name.
BEGIN { FS = "\t" }
$2 == 1 && $3 == "wrong.test" { probe[$1] = 1 }
$2 == 2 && ($1 in probe) { completed[$1] = 1 }
END { exit (length(completed) != expected) }
