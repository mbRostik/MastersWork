pragma circom 2.2.2;
include "node_modules/circomlib/circuits/comparators.circom";
include "node_modules/circomlib/circuits/poseidon.circom";
template Bounded(bits, maximum) {
 signal input value;
 component b=Num2Bits(bits); b.in <== value;
 component c=LessEqThan(bits); c.in[0] <== value; c.in[1] <== maximum; c.out === 1;
}
template Reputation() {
 signal input postCommitment; signal input policyHash;
 signal input author; signal input postId; signal input textDigest;
 signal input saltHigh; signal input saltLow;
 signal input sentiment; signal input toxicity; signal input quality; signal input spam;
 signal input weightSentiment; signal input weightSafety; signal input weightQuality;
 signal input scoreThreshold; signal input toxicityLimit; signal input spamLimit;
 signal input modelDigest; signal input evidenceDigest; signal input version;
 signal output scoreCommitment;
 component subject=Poseidon(3);
 subject.inputs[0] <== author; subject.inputs[1] <== postId; subject.inputs[2] <== textDigest;
 component post=Poseidon(3);
 post.inputs[0] <== subject.out; post.inputs[1] <== saltHigh; post.inputs[2] <== saltLow;
 post.out === postCommitment;
 signal metrics[4];
 metrics[0] <== sentiment; metrics[1] <== toxicity; metrics[2] <== quality; metrics[3] <== spam;
 component bounds[4];
 for(var i=0;i<4;i++){ bounds[i]=Bounded(14,10000); bounds[i].value <== metrics[i]; }
 signal weights[3];
 weights[0] <== weightSentiment; weights[1] <== weightSafety; weights[2] <== weightQuality;
 component wb[3];
 for(var j=0;j<3;j++){ wb[j]=Bounded(7,100); wb[j].value <== weights[j]; }
 weightSentiment+weightSafety+weightQuality === 100;
 component sb=Bounded(20,1000000); sb.value <== scoreThreshold;
 component tb=Bounded(14,10000); tb.value <== toxicityLimit;
 component pb=Bounded(14,10000); pb.value <== spamLimit;
 component wh=Poseidon(3); component th=Poseidon(3); component mh=Poseidon(3); component ph=Poseidon(3);
 wh.inputs[0] <== weightSentiment; wh.inputs[1] <== weightSafety; wh.inputs[2] <== weightQuality;
 th.inputs[0] <== scoreThreshold; th.inputs[1] <== toxicityLimit; th.inputs[2] <== spamLimit;
 mh.inputs[0] <== modelDigest; mh.inputs[1] <== evidenceDigest; mh.inputs[2] <== version;
 ph.inputs[0] <== wh.out; ph.inputs[1] <== th.out; ph.inputs[2] <== mh.out;
 ph.out === policyHash;
 signal parts[3];
 parts[0] <== weightSentiment*sentiment;
 parts[1] <== weightSafety*(10000-toxicity);
 parts[2] <== weightQuality*quality;
 signal composite <== parts[0]+parts[1]+parts[2];
 component threshold=LessThan(20); threshold.in[0] <== scoreThreshold; threshold.in[1] <== composite; threshold.out === 1;
 component moderation=LessEqThan(14); moderation.in[0] <== toxicity; moderation.in[1] <== toxicityLimit; moderation.out === 1;
 component antispam=LessEqThan(14); antispam.in[0] <== spam; antispam.in[1] <== spamLimit; antispam.out === 1;
 component score=Poseidon(3);
 score.inputs[0] <== postCommitment; score.inputs[1] <== composite; score.inputs[2] <== saltHigh;
 scoreCommitment <== score.out;
}
component main {public [postCommitment,policyHash]} = Reputation();
