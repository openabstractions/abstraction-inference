package service

import (
	identity "github.com/openabstractions/abstraction-identity"
	inference "github.com/openabstractions/abstraction-inference/go"
)

// actorBound is receiver.bound for every operator@1 method. A
// process inside an OA box (identity ID-O1) is never an actor (rights
// RIGHTS-B1, box admission ruling §3 condition 2): it is bound as the zero
// Subject with no peer, which every operator method refuses as forbidden
// before any rule is read. selection-operator@2 keeps the ordinary binding:
// a program, a box among them, reads and edits its own policies there
// (INF-R1), and the runtime refuses a box every other scope.
func (r *receiver) actorBound() (inference.Subject, string, *identity.Peer) {
	subject, rung, peer := r.bound()
	if _, boxed := identity.BoxSubjectOf(peer); boxed || identity.ValidOneBoxSubject(subject.Program) {
		return inference.Subject{}, rung, nil
	}
	return subject, rung, peer
}

func (r *operatorReceiver) bound() (inference.Subject, string, *identity.Peer) {
	return r.actorBound()
}

func (r *operatorReceiver) caller() inference.Subject {
	subject, _, _ := r.actorBound()
	return subject
}
