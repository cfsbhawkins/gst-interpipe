#!/bin/sh
#
# The tests are built by two build systems, each from its own list. Check
# that every gst/test_*.c is in both, and that neither lists a test that is
# not there, so that a test cannot be left out of one of them unnoticed.
#
# Usage: check-test-lists.sh [directory holding meson.build and Makefile.am]

dir=${1:-$(dirname "$0")}
cd "$dir" || exit 2

sources=$(ls gst/test_*.c | sed 's/\.c$//' | sort)

meson=$(sed -n "s|^[^#]*'\(gst/test_[A-Za-z0-9_]*\)\.c'.*|\1|p" meson.build |
    sort)

autotools=$(awk '
    /^check_PROGRAMS[ \t]*=/ { listing = 1 }
    listing {
      n = split($0, words, /[ \t\\]+/)
      for (i = 1; i <= n; i++)
        if (words[i] ~ /^gst\/test_/)
          print words[i]
      if ($0 !~ /\\$/)
        listing = 0
    }' Makefile.am | sort)

status=0

# compare <build file> <the tests it lists>
compare ()
{
  listed=$(echo $2)
  for t in $sources; do
    case " $listed " in
      *" $t "*) ;;
      *) echo "$1 does not list $t"; status=1 ;;
    esac
  done
  for t in $listed; do
    if [ ! -f "$t.c" ]; then
      echo "$1 lists $t, but there is no $t.c"
      status=1
    fi
  done
}

if [ -z "$sources" ]; then
  echo "No tests found in $dir/gst"
  exit 2
fi

compare meson.build "$meson"
compare Makefile.am "$autotools"

exit $status
