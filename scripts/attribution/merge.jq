# Merge a fresh scan (.[1]) into the committed DEPENDENCY_ATTRIBUTION (.[0]); see attribution/README.md.
(.[0] | map({"\(.Name)@\(.Version)": .}) | add) as $old |
(.[1] | map({"\(.Name)@\(.Version)": .}) | add) as $new |
$new | to_entries | map(
    .value as $newDep |
    ($old[.key] // {}) as $oldDep |
    $newDep |
    if ($newDep.License == "UNKNOWN" and $oldDep.License != "UNKNOWN" and $oldDep.License != null and $oldDep.Version == $newDep.Version) then .License = $oldDep.License else . end |
    if ($newDep.NoticeText == "UNKNOWN" and $oldDep.NoticeText != "UNKNOWN" and $oldDep.NoticeText != null and $oldDep.Version == $newDep.Version) then .NoticeText = $oldDep.NoticeText else . end |
    if ($newDep.LicenseText == "UNKNOWN" and $oldDep.LicenseText != "UNKNOWN" and $oldDep.LicenseText != null and $oldDep.Version == $newDep.Version) then .LicenseText = $oldDep.LicenseText else . end
) | sort_by(.Name)
