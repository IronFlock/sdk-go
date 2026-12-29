// Holds a conversation with one of the app's own AI agents, follows its
// messages in the table ai-messages, and offers the agent a tool — a device
// function — that records which conversation and which person called it.
//
//	go run . -user 1234 -agent case   # 1234: the account key of a project member
package main

import (
	"context"
	"flag"
	"log"
	"time"

	ironflock "github.com/ironflock/sdk-go"
)

// The agent comes from the app's .ironflock/ai-template.yml; its tool
// create_case calls the device function registered below. The table "cases"
// is declared in the app's data template.
func main() {
	user := flag.Int("user", 0, "account key of a project member the conversation runs for")
	agent := flag.String("agent", "case", "name of one of the app's agents")
	flag.Parse()

	ifl, err := ironflock.New()
	if err != nil {
		log.Fatal(err)
	}
	err = ifl.Run(context.Background(), func(ctx context.Context) error {
		// A tool of the agent. CallContextFrom names the conversation, the
		// agent and the person when an AI agent called it; nil for any other
		// caller (a board's action, another device).
		_, err := ifl.RegisterDeviceFunction(ctx, "create_case", func(ctx context.Context, inv *ironflock.Invocation) (any, error) {
			title, _ := inv.Kwargs["title"].(string)
			row := ironflock.Row{"tsp": time.Now(), "title": title}
			if cc := ironflock.CallContextFrom(ctx); cc != nil {
				row["conversation_id"] = cc.ConversationID
				row["reported_by"] = cc.AccountID
				log.Printf("agent %q creates case %q in conversation %s", cc.Agent, title, cc.ConversationID)
			}
			if _, err := ifl.AppendToTable(ctx, "cases", row); err != nil {
				return nil, err
			}
			return map[string]any{"created": title}, nil
		})
		if err != nil {
			return err
		}

		// Every finished message and tool call of the app's conversations.
		if _, err := ifl.SubscribeToTable(ctx, "ai-messages", func(ev *ironflock.Event) {
			row := ev.Row()
			log.Printf("%v [%v] %v", row["conversation_id"], row["role"], row["text"])
		}); err != nil {
			return err
		}
		if *user <= 0 {
			log.Print("no -user given: serving the tool only")
			<-ctx.Done()
			return nil
		}

		id, err := ifl.CreateConversation(ctx, *user, *agent, &ironflock.ConversationOptions{
			Scope:   map[string]any{"case_id": "C-1042"},
			Context: map[string]any{"language": "en"},
		})
		if err != nil {
			// e.g. ironflock.ai.not_a_member, ironflock.ai.agent_not_found,
			// ironflock.ai.rate_limited
			log.Printf("refused (%s)", ironflock.WampURI(err))
			return err
		}
		log.Printf("conversation %s started", id)

		// The SDK sets no time limit on a turn: bound the wait. When it ends,
		// the turn goes on; CancelConversation stops it.
		pctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		reply, err := ifl.SendPrompt(pctx, id, "Open a case for the leaking pump in hall 3.", nil)
		if err != nil {
			if ctx.Err() == nil {
				_ = ifl.CancelConversation(ctx, id)
			}
			return err
		}
		switch {
		case reply.Queued:
			log.Printf("queued (outcome %q): follow the conversation in ai-messages", reply.Outcome)
		case !reply.Success:
			log.Printf("the turn failed: %s", reply.Error)
		default:
			log.Printf("answer: %s (tools %v)", reply.Response, reply.ToolsUsed)
		}
		<-ctx.Done()
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
}
