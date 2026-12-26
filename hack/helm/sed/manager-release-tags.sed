/^        command:$/i\
        {{- if eq (toString .Values.manager.releaseTags) "false" }}\
        - --release-tags=false\
        {{- end }}
