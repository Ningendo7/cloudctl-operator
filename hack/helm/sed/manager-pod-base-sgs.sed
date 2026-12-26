/^        command:$/i\
        {{- with .Values.manager.podBaseSecurityGroupIds }}\
        - --pod-base-security-group-ids={{ join "," . }}\
        {{- end }}
